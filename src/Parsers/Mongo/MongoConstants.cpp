#include <Parsers/Mongo/MongoConstants.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <tuple>
#include <vector>
#include <Core/Field.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/parseDateTimeBestEffort.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Mongo/Utils.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int LOGICAL_ERROR;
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

/// The value of an Extended JSON number wrapper is a string in the canonical form and a number
/// in the relaxed one; both are accepted.
template <typename T>
T extendedJSONNumber(const rapidjson::Value & value, std::string_view wrapper)
{
    if (value.IsString())
    {
        auto text = stringView(value);
        T result{};
        ReadBufferFromMemory buffer(text.data(), text.size());
        if (!tryReadText(result, buffer) || !buffer.eof())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '{}' is not a number: '{}'", wrapper, text);
        return result;
    }
    if constexpr (std::is_floating_point_v<T>)
    {
        if (value.IsNumber())
            return static_cast<T>(value.GetDouble());
    }
    else
    {
        /// The relaxed form must be in the range of the type the wrapper declares, as the
        /// canonical one is: `{"$numberInt": 2147483648}` is rejected rather than wrapped around.
        if (value.IsInt64())
        {
            Int64 number = value.GetInt64();
            if (number < static_cast<Int64>(std::numeric_limits<T>::min()) || number > static_cast<Int64>(std::numeric_limits<T>::max()))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value {} of '{}' is out of the range of its type", number, wrapper);
            return static_cast<T>(number);
        }
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '{}' must be a number or a string", wrapper);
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
        return makeASTFunction(
            "CAST", makeLiteral(Field(String(text))), makeLiteral(Field(String(fmt::format("Decimal128({})", *scale)))));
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

/// The pattern and the options of the Extended JSON form of a BSON regular expression, the value
/// of a `$regularExpression` member.
std::pair<std::string_view, std::string_view> readExtendedJSONRegularExpression(const rapidjson::Value & value)
{
    if (!value.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '$regularExpression' must be a document");
    auto pattern_it = value.FindMember("pattern");
    if (pattern_it == value.MemberEnd() || !pattern_it->value.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'$regularExpression' must have a string 'pattern'");
    /// A present `options` member that is not a string is rejected, as `$options` is: dropping it
    /// would run the expression with other flags than the request names.
    std::string_view options;
    if (auto options_it = value.FindMember("options"); options_it != value.MemberEnd())
    {
        if (!options_it->value.IsString())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'options' of '$regularExpression' must be a string");
        options = stringView(options_it->value);
    }
    return {stringView(pattern_it->value), options};
}

}

std::optional<std::string> tryParseMongoRegularExpression(const rapidjson::Value & value)
{
    if (!value.IsObject())
        return std::nullopt;

    std::string_view pattern;
    std::string_view options;

    if (auto it = value.FindMember("$regularExpression"); it != value.MemberEnd())
    {
        std::tie(pattern, options) = readExtendedJSONRegularExpression(it->value);
    }
    else if (auto regex_it = value.FindMember("$regex"); regex_it != value.MemberEnd())
    {
        if (regex_it->value.IsObject())
        {
            /// The driver sends a BSON regular expression under `$regex`, which reaches here as its
            /// Extended JSON form: `{"$regularExpression": {"pattern": ..., "options": ...}}`, or
            /// `{"$regex": <pattern>, "$options": <options>}` in the legacy one.
            const auto & nested = regex_it->value;
            if (auto nested_it = nested.FindMember("$regularExpression"); nested_it != nested.MemberEnd())
            {
                std::tie(pattern, options) = readExtendedJSONRegularExpression(nested_it->value);
            }
            else if (auto legacy_it = nested.FindMember("$regex"); legacy_it != nested.MemberEnd() && legacy_it->value.IsString())
            {
                pattern = stringView(legacy_it->value);
                if (auto options_it = nested.FindMember("$options"); options_it != nested.MemberEnd())
                {
                    if (!options_it->value.IsString())
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '$options' must be a string");
                    options = stringView(options_it->value);
                }
            }
            else
                return std::nullopt;
        }
        else if (regex_it->value.IsString())
            pattern = stringView(regex_it->value);
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '$regex' must be a string");

        /// The `$options` next to `$regex` apply to a BSON regular expression as well as to a string
        /// pattern. As in Mongo, a regular expression that carries its own options cannot be combined
        /// with `$options`: there would be two sets of flags to choose from.
        if (auto options_it = value.FindMember("$options"); options_it != value.MemberEnd())
        {
            if (!options_it->value.IsString())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '$options' must be a string");
            if (!options.empty())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "The options of a regular expression are set in both '$regex' and '$options'");
            options = stringView(options_it->value);
        }
    }
    else
        return std::nullopt;

    return applyMongoRegularExpressionOptions(pattern, options);
}

std::string applyMongoRegularExpressionOptions(std::string_view pattern, std::string_view options)
{
    /** RE2 spells the Mongo options as inline flags: `i`, `m` and `s` have the same meaning in both,
      * and `u` only says the pattern is UTF-8, which RE2 already is. ClickHouse compiles a pattern
      * with the dot matching a newline, while Mongo's dot only matches it with the `s` option, so
      * the flag is always spelled out: turned on with `s`, and off without it. RE2 has no extended
      * mode, so the `x` option is rejected rather than forwarded as a flag RE2 does not know.
      */
    bool dot_matches_newline = false;
    std::string flags;
    for (char option : options)
    {
        switch (option)
        {
            case 'i': [[fallthrough]];
            case 'm':
                if (!flags.contains(option))
                    flags.push_back(option);
                break;
            case 's':
                dot_matches_newline = true;
                break;
            case 'u':
                break;
            case 'x':
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The extended regular expression option 'x' is not supported");
            default:
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported regular expression option '{}'", option);
        }
    }

    if (dot_matches_newline)
        flags.push_back('s');
    else
        flags.append("-s");
    return "(?" + flags + ")" + std::string(pattern);
}

bool isMongoExtendedJSONWrapper(const rapidjson::Value & value)
{
    if (!value.IsObject() || value.ObjectEmpty())
        return false;
    auto name = stringView(value.MemberBegin()->name);
    return !name.empty() && name.front() == '$';
}

ConstantCategory constantCategory(const rapidjson::Value & value)
{
    if (value.IsBool())
        return ConstantCategory::Boolean;
    if (value.IsNumber())
        return ConstantCategory::Number;
    if (value.IsString())
        return ConstantCategory::String;
    if (value.IsObject() && value.MemberCount() == 1)
    {
        auto wrapper = stringView(value.MemberBegin()->name);
        if (wrapper == "$numberInt" || wrapper == "$numberLong" || wrapper == "$numberDouble" || wrapper == "$numberDecimal")
            return ConstantCategory::Number;
        /// An `ObjectId` is stored as its hexadecimal text.
        if (wrapper == "$oid")
            return ConstantCategory::String;
        if (wrapper == "$date")
            return ConstantCategory::Date;
    }
    return ConstantCategory::Other;
}

ASTPtr makeFieldOfAnotherCategory(const std::string & field, ConstantCategory category)
{
    /// The types of a category, as they are written inside the wrappers of the regular expression below.
    static constexpr std::string_view boolean_types = "Bool";
    static constexpr std::string_view number_types = R"(U?Int\d+|B?Float\d+|Decimal\d*\(.*\))";
    static constexpr std::string_view string_types = R"(String|FixedString\(\d+\))";
    static constexpr std::string_view date_types = R"(Date|Date32|DateTime(64)?(\(.*\))?)";

    if (category == ConstantCategory::Other)
        return nullptr;

    /// A boolean only matches a `Bool`; a number, a string or a date matches any type that is not of
    /// another of the categories.
    const bool requires_the_types = category == ConstantCategory::Boolean;
    VectorWithMemoryTracking<std::string_view> types = {boolean_types};
    if (!requires_the_types)
    {
        if (category != ConstantCategory::Number)
            types.push_back(number_types);
        if (category != ConstantCategory::String)
            types.push_back(string_types);
        if (category != ConstantCategory::Date)
            types.push_back(date_types);
    }
    auto pattern = fmt::format(R"(^((Array|Nullable|LowCardinality)\()*({})\)*$)", fmt::join(types, "|"));

    /// The types of the pattern are the ones of the category for a boolean, and the ones of the
    /// other categories otherwise.
    ASTPtr matches = makeASTFunction(
        "match", makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(field)), make_intrusive<ASTLiteral>(Field(pattern)));
    if (requires_the_types)
        return makeASTFunction("not", std::move(matches));
    return matches;
}

/** Whether the elements of `field`, flattened through all levels of its arrays, are `Dynamic`: a
  * `Dynamic` field and an `Array(Dynamic)` one, which a wire insert infers for an array that starts
  * with a `null`, e.g. `[null, 7]`. A constant.
  */
static ASTPtr makeHasDynamicElements(const std::string & field)
{
    return makeASTFunction(
        "match",
        makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(field)),
        make_intrusive<ASTLiteral>(Field(String(R"(^(Array\()*Dynamic)"))));
}

std::array<ASTPtr, 3> makeNumericConstantRepresentations(const std::string & field, const ASTPtr & constant)
{
    std::array<ASTPtr, 3> result{constant, nullptr, nullptr};
    const auto * literal = constant->as<ASTLiteral>();
    if (!literal)
        return result;

    const auto & value = literal->value;
    std::optional<Int64> as_integer;
    std::optional<Float64> as_double;
    if (value.getType() == Field::Types::Int64)
    {
        as_integer = value.safeGet<Int64>();
        /// The range is checked before the conversion back: `Int64` max rounds up to 2^63, which
        /// does not fit into `Int64`, and converting it back would be undefined behavior.
        const auto number = static_cast<Float64>(*as_integer);
        if (std::abs(number) < 0x1p63 && static_cast<Int64>(number) == *as_integer)
            as_double = number;
    }
    else if (value.getType() == Field::Types::UInt64)
    {
        auto number = value.safeGet<UInt64>();
        if (number <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            as_integer = static_cast<Int64>(number);
        if (static_cast<Float64>(number) < 0x1p64 && static_cast<UInt64>(static_cast<Float64>(number)) == number)
            as_double = static_cast<Float64>(number);
    }
    else if (value.getType() == Field::Types::Float64)
    {
        auto number = value.safeGet<Float64>();
        as_double = number;
        if (std::isfinite(number) && std::trunc(number) == number && number >= -0x1p63 && number < 0x1p63)
            as_integer = static_cast<Int64>(number);
    }
    else
        return result;

    auto representation = [&](const char * dynamic_type)
    {
        auto type = makeASTFunction(
            "if",
            makeHasDynamicElements(field),
            make_intrusive<ASTLiteral>(Field(String(dynamic_type))),
            makeASTFunction("toTypeName", constant->clone()));
        return makeASTFunction("CAST", constant->clone(), std::move(type));
    };
    if (as_integer)
        result[1] = representation("Int64");
    if (as_double)
        result[2] = representation("Float64");
    return result;
}

ASTPtr makeNumericArrayRepresentation(const std::string & field, ASTs constants, const char * dynamic_type)
{
    /** The type of an array of number literals is the least supertype of the types of its elements,
      * which depends only on the widest signed type, the widest unsigned type and whether there is a
      * `Float64`. The type of a literal widens with the magnitude of its value, so the smallest and
      * the largest signed literals, the largest unsigned one and any floating point one give the
      * array the same type as all of them, and the type of the field is tested on that short array
      * instead of on a copy of the whole list.
      */
    const ASTLiteral * min_signed = nullptr;
    const ASTLiteral * max_signed = nullptr;
    const ASTLiteral * max_unsigned = nullptr;
    const ASTLiteral * any_float = nullptr;
    for (const auto & constant : constants)
    {
        const auto & literal = constant->as<const ASTLiteral &>();
        const auto & value = literal.value;
        if (value.getType() == Field::Types::Int64)
        {
            if (!min_signed || value.safeGet<Int64>() < min_signed->value.safeGet<Int64>())
                min_signed = &literal;
            if (!max_signed || value.safeGet<Int64>() > max_signed->value.safeGet<Int64>())
                max_signed = &literal;
        }
        else if (value.getType() == Field::Types::UInt64)
        {
            if (!max_unsigned || value.safeGet<UInt64>() > max_unsigned->value.safeGet<UInt64>())
                max_unsigned = &literal;
        }
        else if (value.getType() == Field::Types::Float64)
        {
            if (!any_float)
                any_float = &literal;
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A number literal is expected, got {}", value.getTypeName());
    }

    auto sample = makeASTFunction("array");
    VectorWithMemoryTracking<const ASTLiteral *> representatives;
    for (const auto * literal : {min_signed, max_signed, max_unsigned, any_float})
    {
        if (!literal || std::ranges::find(representatives, literal) != representatives.end())
            continue;
        representatives.push_back(literal);
        sample->arguments->children.push_back(literal->clone());
    }

    auto type = makeASTFunction(
        "if",
        makeHasDynamicElements(field),
        make_intrusive<ASTLiteral>(Field(fmt::format("Array({})", dynamic_type))),
        makeASTFunction("toTypeName", std::move(sample)));

    auto array = makeASTFunction("array");
    array->arguments->children = std::move(constants);
    return makeASTFunction("CAST", std::move(array), std::move(type));
}

ASTPtr withTypeBracket(const std::string & field, ConstantCategory category, ASTPtr condition)
{
    auto of_another_category = makeFieldOfAnotherCategory(field, category);
    if (!of_another_category)
        return condition;
    return makeASTFunction("and", makeASTFunction("not", std::move(of_another_category)), std::move(condition));
}

std::pair<std::string, rapidjson::Value> convertMongoExtendedJSONWrapper(
    const rapidjson::Value & wrapper, std::string_view field_name, rapidjson::Document::AllocatorType & allocator)
{
    const auto & member = *wrapper.MemberBegin();
    auto name = stringView(member.name);

    if (name == "$oid" && member.value.IsString())
    {
        rapidjson::Value value;
        value.CopyFrom(member.value, allocator);
        return {"String", std::move(value)};
    }

    /// The three fixed width numbers accept the same two spellings as `tryParseMongoConstant` -
    /// a string in the canonical form, a number in the relaxed one - so that a number nested in an
    /// embedded document is accepted exactly where the same number at the top level is.
    if (name == "$numberInt")
        return {"Int32", rapidjson::Value(extendedJSONNumber<Int32>(member.value, name))};
    if (name == "$numberLong")
        return {"Int64", rapidjson::Value(extendedJSONNumber<Int64>(member.value, name))};
    if (name == "$numberDouble")
    {
        auto number = extendedJSONNumber<Float64>(member.value, name);
        /// The converted document travels as JSON text, which has no spelling for these; the writer
        /// would refuse them and the document would be cut short.
        if (!std::isfinite(number))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The value '{}' of '$numberDouble'{} cannot be stored in a document: only a finite number can",
                member.value.IsString() ? std::string(stringView(member.value)) : std::to_string(number),
                describeMongoField(field_name));
        return {"Float64", rapidjson::Value(number)};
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
        /// written as text in UTC with the `Z` suffix, so that the text names the instant whatever
        /// reads it: a `DateTime64` column of another time zone, or a `JSON` column that infers a
        /// `DateTime64` from the text in the time zone of the session. The insert reads it with
        /// `date_time_input_format = 'best_effort'`, which understands the suffix.
        std::optional<Int64> milliseconds;
        if (member.value.IsString())
        {
            /// The relaxed form is an ISO 8601 string, read the way `parseDateTime64BestEffort`
            /// reads it for the top level constant, in UTC. It goes straight to the stored text.
            auto text = stringView(member.value);
            ReadBufferFromMemory buffer(text.data(), text.size());
            DateTime64 parsed;
            const auto & utc = DateLUT::instance("UTC");
            if (!tryParseDateTime64BestEffort(parsed, 3, buffer, utc, utc) || !buffer.eof())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "The value '{}' of '$date'{} is not a date", text, describeMongoField(field_name));
            WriteBufferFromOwnString formatted;
            writeDateTimeText(parsed, 3, formatted, utc);
            writeChar('Z', formatted);
            rapidjson::Value value;
            value.SetString(formatted.str().c_str(), static_cast<rapidjson::SizeType>(formatted.str().size()), allocator);
            return {"DateTime64(3, 'UTC')", std::move(value)};
        }
        if (member.value.IsInt64())
            milliseconds = member.value.GetInt64();
        else if (member.value.IsObject() && member.value.MemberCount() == 1
                 && stringView(member.value.MemberBegin()->name) == "$numberLong" && member.value.MemberBegin()->value.IsString())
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
            writeDateTimeText(DateTime64(*milliseconds), 3, formatted, DateLUT::instance("UTC"));
            writeChar('Z', formatted);
            rapidjson::Value value;
            value.SetString(formatted.str().c_str(), static_cast<rapidjson::SizeType>(formatted.str().size()), allocator);
            return {"DateTime64(3, 'UTC')", std::move(value)};
        }
    }

    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "The BSON type '{}'{} is not supported by an insert",
        name,
        describeMongoField(field_name));
}

rapidjson::Value convertMongoExtendedJSONWrappersDeep(
    const rapidjson::Value & value, std::string_view field_name, rapidjson::Document::AllocatorType & allocator)
{
    if (isMongoExtendedJSONWrapper(value))
    {
        /// A date is converted into text with the `Z` suffix, see `convertMongoExtendedJSONWrapper`.
        return std::move(convertMongoExtendedJSONWrapper(value, field_name, allocator).second);
    }

    if (value.IsObject())
    {
        rapidjson::Value out(rapidjson::kObjectType);
        for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
        {
            rapidjson::Value key;
            key.CopyFrom(it->name, allocator);
            rapidjson::Value converted = convertMongoExtendedJSONWrappersDeep(it->value, field_name, allocator);
            out.AddMember(key, converted, allocator);
        }
        return out;
    }

    if (value.IsArray())
    {
        rapidjson::Value out(rapidjson::kArrayType);
        for (const auto & element : value.GetArray())
        {
            rapidjson::Value converted = convertMongoExtendedJSONWrappersDeep(element, field_name, allocator);
            out.PushBack(converted, allocator);
        }
        return out;
    }

    rapidjson::Value out;
    out.CopyFrom(value, allocator);
    return out;
}

ASTPtr makeMongoJSONValue(const rapidjson::Value & value, std::string_view field_name)
{
    /// The wrappers are converted before the document is serialized, so that a `{"$date": ...}` of
    /// an embedded document becomes the same stored value the wire insert path writes rather than
    /// a `JSON` object with a `$`-named field.
    rapidjson::Document converted_document;
    auto converted = convertMongoExtendedJSONWrappersDeep(value, field_name, converted_document.GetAllocator());

    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    converted.Accept(writer);

    return makeASTFunction("CAST", makeLiteral(Field(String(buffer.GetString(), buffer.GetSize()))), makeLiteral(Field(String("JSON"))));
}

}

}
