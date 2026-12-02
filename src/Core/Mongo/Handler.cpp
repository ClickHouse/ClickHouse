#include <Core/Mongo/DocumentReply.h>
#include <Core/Mongo/Handler.h>

#include <algorithm>
#include <charconv>
#include <cmath>
#include <limits>
#include <memory>
#include <optional>
#include <unordered_set>
#include <base/defines.h>
#include <Core/DecimalFunctions.h>
#include <Core/Mongo/Document.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>
#include <Core/Mongo/Handlers/IsMaster.h>
#include <Core/Mongo/MongoProtocol.h>
#include <Core/Mongo/Wire/OpMessage.h>
#include <Core/Mongo/Wire/OpQuery.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <bson/bson.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/parseDateTimeBestEffort.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>

#include <rapidjson/document.h>
#include <rapidjson/memorystream.h>
#include <rapidjson/reader.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

namespace DB::ErrorCodes
{
extern const int ACCESS_DENIED;
extern const int BAD_ARGUMENTS;
extern const int LIMIT_EXCEEDED;
extern const int NOT_IMPLEMENTED;
extern const int UNKNOWN_DATABASE;
extern const int UNKNOWN_TABLE;
}

namespace DB::FailPoints
{
extern const char mongo_pause_after_namespace_probe[];
}

namespace DB::MongoProtocol
{

void validateWriteConcern(const rapidjson::Value & json, const char * command)
{
    auto it = json.FindMember("writeConcern");
    if (it == json.MemberEnd() || it->value.IsNull())
        return;

    if (!it->value.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'writeConcern' of the '{}' command must be a document", command);

    for (auto field = it->value.MemberBegin(); field != it->value.MemberEnd(); ++field)
    {
        const std::string_view name(field->name.GetString(), field->name.GetStringLength());

        /// `wtimeout` bounds a wait that never happens: a write is acknowledged when it returns.
        if (name == "wtimeout" || name == "wtimeoutMS")
            continue;

        if (name == "w")
        {
            if (field->value.IsNumber() && field->value.GetDouble() == 1)
                continue;
            if (field->value.IsString() && std::string_view(field->value.GetString(), field->value.GetStringLength()) == "majority")
                continue;
            /// `w: 0` asks for a write that is not acknowledged: the client does not wait for a reply
            /// and the server does not report a write error. Every write of this endpoint runs the
            /// statement and answers with its result, so accepting `w: 0` would answer a stronger
            /// contract than the one asked for - and, worse, would make a failed write look like a
            /// successful one to a client that expects no reply at all.
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The 'writeConcern' of the '{}' command asks for a 'w' this server cannot honour: a write goes to one table and is "
                "always acknowledged, so only 'w: 1' and 'w: \"majority\"' are supported",
                command);
        }

        if ((name == "j" || name == "fsync") && field->value.IsBool() && !field->value.GetBool())
            continue;

        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The '{}' field of the 'writeConcern' of the '{}' command is not supported: it would be acknowledged without being honoured",
            name,
            command);
    }
}

void validateReadConcern(const rapidjson::Value & json, const char * command)
{
    auto it = json.FindMember("readConcern");
    if (it == json.MemberEnd() || it->value.IsNull())
        return;

    if (!it->value.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'readConcern' of the '{}' command must be a document", command);

    for (auto field = it->value.MemberBegin(); field != it->value.MemberEnd(); ++field)
    {
        const std::string_view name(field->name.GetString(), field->name.GetStringLength());

        /// A read of one table sees everything that has been written to it, which is what `local`,
        /// `available` and `majority` ask for on a server that is not a replica set. A `snapshot` or
        /// a `linearizable` read, and a read pinned to a cluster time, are contracts this endpoint
        /// cannot keep, so they are refused rather than answered with a plain read.
        if (name == "level")
        {
            if (!field->value.IsString())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "The 'level' of the 'readConcern' of the '{}' command must be a string", command);

            const std::string_view level(field->value.GetString(), field->value.GetStringLength());
            if (level == "local" || level == "available" || level == "majority")
                continue;
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The 'readConcern' of the '{}' command asks for a 'level' this server cannot honour: a read goes to one table, so only "
                "'local', 'available' and 'majority' are supported",
                command);
        }

        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The '{}' field of the 'readConcern' of the '{}' command is not supported: it would be acknowledged without being honoured",
            name,
            command);
    }
}

static bool isGenericCommandField(std::string_view name)
{
    /// The fields a driver attaches to every command it sends. They name the target database, the
    /// session, the read preference and the version of the API, none of which changes what the
    /// command answers here. `writeConcern` and `readConcern` are checked apart, by the validators
    /// above, and `comment` is carried by the query text of the statement rather than dropped.
    static const std::unordered_set<std::string_view> generic_fields{
        "$db",
        "$audit",
        "$client",
        "$clusterTime",
        "$configServerState",
        "$readPreference",
        "apiDeprecationErrors",
        "apiStrict",
        "apiVersion",
        "comment",
        "lsid",
        "readConcern",
        "writeConcern",
    };
    return generic_fields.contains(name);
}

void rejectUnsupportedCommandFields(
    const rapidjson::Value & json, const std::unordered_set<String> & supported, const char * command)
{
    if (!json.IsObject())
        return;

    validateReadConcern(json, command);

    for (auto field = json.MemberBegin(); field != json.MemberEnd(); ++field)
    {
        const std::string_view name(field->name.GetString(), field->name.GetStringLength());

        /// The command field itself names the collection the command is about.
        if (name == command || isGenericCommandField(name))
            continue;

        /// `maxTimeMS` bounds how long the command may run and is answered with `MaxTimeMSExpired`
        /// when it is exceeded. Nothing here stops a query at that bound, so a bound that asks for
        /// anything is refused rather than ignored; `0`, which is what a driver sends when no
        /// timeout is configured, asks for nothing.
        if (name == "maxTimeMS")
        {
            if (field->value.IsNull() || (field->value.IsNumber() && field->value.GetDouble() == 0))
                continue;
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The 'maxTimeMS' of a '{}' command is not supported: the command would run past the bound it asks for",
                command);
        }

        if (!supported.contains(String(name)))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The '{}' field of a '{}' command is not supported: it would be answered as a command that does not ask for it",
                name,
                command);
    }
}

void rejectNonEmptyDocumentOption(const rapidjson::Value & json, const char * name, const char * command)
{
    auto it = json.FindMember(name);
    if (it == json.MemberEnd() || it->value.IsNull())
        return;
    if (!it->value.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The '{}' of a '{}' command must be a document", name, command);
    if (!it->value.ObjectEmpty())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The '{}' of a '{}' command is not supported: it would be answered as a command that does not ask for it",
            name,
            command);
}

std::optional<String> getNameEqualityFilter(const rapidjson::Value & json, const char * command)
{
    auto it = json.FindMember("filter");
    if (it == json.MemberEnd() || it->value.IsNull())
        return std::nullopt;
    if (!it->value.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'filter' of a '{}' command must be a document", command);
    if (it->value.ObjectEmpty())
        return std::nullopt;

    if (it->value.MemberCount() == 1)
    {
        auto name = it->value.FindMember("name");
        if (name != it->value.MemberEnd() && name->value.IsString())
            return String(name->value.GetString(), name->value.GetStringLength());
    }

    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "The 'filter' of a '{}' command is supported only as an equality on 'name': anything else would be answered as a command "
        "that does not ask for it",
        command);
}

std::optional<bool> getBoolOption(const rapidjson::Value & json, const char * name, const char * command)
{
    auto it = json.FindMember(name);
    if (it == json.MemberEnd() || it->value.IsNull())
        return std::nullopt;
    if (!it->value.IsBool())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The '{}' of a '{}' command must be a boolean", name, command);
    return it->value.GetBool();
}

void validateHintOption(const rapidjson::Value & json, const char * command)
{
    auto it = json.FindMember("hint");
    if (it == json.MemberEnd() || it->value.IsNull())
        return;
    if (!it->value.IsString() && !it->value.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'hint' of a '{}' command must be a string or a document", command);
}

void rejectUnsupportedFields(
    const rapidjson::Value & json, const std::unordered_set<String> & supported, const char * what, const char * command)
{
    if (!json.IsObject())
        return;

    for (auto field = json.MemberBegin(); field != json.MemberEnd(); ++field)
    {
        String name(field->name.GetString(), field->name.GetStringLength());
        if (!supported.contains(name))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The '{}' of the {} of a '{}' command is not supported", name, what, command);
    }
}

std::vector<std::string> splitByNewline(const std::string & s)
{
    std::vector<std::string> result;
    ReadBufferFromString in(s);

    while (!in.eof())
    {
        String line;
        readStringUntilNewlineInto(line, in);
        if (!in.eof())
            in.ignore();
        result.push_back(std::move(line));
    }

    return result;
}

/// Tells whether the value of a filter field is an embedded document, as opposed to the operators
/// applied to the field it is the value of, or an Extended JSON wrapper of one value.
static bool isEmbeddedDocument(const rapidjson::Value & value)
{
    if (!value.IsObject() || value.ObjectEmpty())
        return false;

    for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
    {
        std::string_view name(it->name.GetString(), it->name.GetStringLength());
        if (name.empty() || name.front() == '$')
            return false;
    }
    return true;
}

/** Validates the fields of a filter document. `{"profile": {"name": "x"}}` asks for the documents
  * whose `profile` is exactly `{"name": "x"}`, while `{"profile.name": "x"}` also matches one whose
  * `profile` has other fields besides. The nested fields of a document are columns or paths of their
  * own here, and the exact equality of a whole embedded document cannot be expressed over them, so
  * such a filter is refused rather than answered as the wider dotted one - which a `delete` would
  * turn into documents removed that the request did not select.
  *
  * Only the places where a filter names fields are walked: the filters `$and`, `$or` and `$nor`
  * combine. `$expr` holds an aggregation expression, whose documents are the arguments of its
  * operators, and the operand of a field operator is a value; both are left as they are.
  */
static void validateFilterFields(const rapidjson::Value & filter)
{
    if (!filter.IsObject())
        return;

    for (auto it = filter.MemberBegin(); it != filter.MemberEnd(); ++it)
    {
        std::string_view name(it->name.GetString(), it->name.GetStringLength());
        if (name == "$and" || name == "$or" || name == "$nor")
        {
            if (it->value.IsArray())
                for (const auto & element : it->value.GetArray())
                    validateFilterFields(element);
            continue;
        }

        if (!name.empty() && name.front() != '$' && isEmbeddedDocument(it->value))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The filter of the field '{}' is an embedded document, which asks for the documents whose '{}' is exactly that document: "
                "this is not supported, name the nested fields with their dotted paths instead, as in '{}.<field>'",
                name, name, name);
    }
}

namespace
{

/** Appends an unsigned integer that does not fit a signed 64-bit one, which is the widest integer
  * BSON has. A `double` would lose its low digits, so the value goes as a BSON decimal128 - the
  * type a Mongo client spells as `$numberDecimal` - which holds 34 significant digits and
  * therefore every `UInt64` exactly.
  */
void appendLargeUInt64(bson_t * document, const String & key, UInt64 value)
{
    const int key_length = static_cast<int>(key.size());
    auto text = std::to_string(value);
    bson_decimal128_t decimal;
    if (bson_decimal128_from_string(text.c_str(), &decimal))
        bson_append_decimal128(document, key.data(), key_length, &decimal);
    else
        bson_append_utf8(document, key.data(), key_length, text.data(), static_cast<int>(text.size()));
}

/// Appends a JSON value whose column type says no more than the JSON itself: the shape of the
/// value is kept, and a number becomes the narrowest of `int32`/`int64`/`double` that holds it.
void appendUntypedValue(bson_t * document, const String & key, const rapidjson::Value & value)
{
    const int key_length = static_cast<int>(key.size());

    if (value.IsNull())
    {
        bson_append_null(document, key.data(), key_length);
    }
    else if (value.IsBool())
    {
        bson_append_bool(document, key.data(), key_length, value.GetBool());
    }
    else if (value.IsInt())
    {
        bson_append_int32(document, key.data(), key_length, value.GetInt());
    }
    else if (value.IsInt64())
    {
        bson_append_int64(document, key.data(), key_length, value.GetInt64());
    }
    else if (value.IsUint64())
    {
        /// BSON has no unsigned type, so what does not fit a signed 64-bit integer goes as a
        /// decimal128, which holds it exactly.
        UInt64 unsigned_value = value.GetUint64();
        if (unsigned_value <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            bson_append_int64(document, key.data(), key_length, static_cast<Int64>(unsigned_value));
        else
            appendLargeUInt64(document, key, unsigned_value);
    }
    else if (value.IsNumber())
    {
        bson_append_double(document, key.data(), key_length, value.GetDouble());
    }
    else if (value.IsString())
    {
        bson_append_utf8(document, key.data(), key_length, value.GetString(), static_cast<int>(value.GetStringLength()));
    }
    else if (value.IsObject())
    {
        bson_t child;
        bson_append_document_begin(document, key.data(), key_length, &child);
        for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
            appendUntypedValue(&child, it->name.GetString(), it->value);
        bson_append_document_end(document, &child);
    }
    else if (value.IsArray())
    {
        bson_t child;
        bson_append_array_begin(document, key.data(), key_length, &child);
        size_t index = 0;
        for (const auto & element : value.GetArray())
            appendUntypedValue(&child, std::to_string(index++), element);
        bson_append_array_end(document, &child);
    }
}

/// The milliseconds since the Unix epoch of a `DateTime64` value, which is what a BSON date holds.
Int64 dateTime64ToMilliseconds(DateTime64 value, UInt32 scale)
{
    if (scale >= 3)
        return value.value / DecimalUtils::scaleMultiplier<Int64>(scale - 3);
    return value.value * DecimalUtils::scaleMultiplier<Int64>(3 - scale);
}

/** The events of a JSON text passed on to a document, except that the parser hands over every
  * number as its text (`kParseNumbersAsStringsFlag`): the ones that fit a 64-bit integer or are not
  * integers become the numbers RapidJSON would have built, and an integer that does not fit 64 bits
  * becomes the string of its digits, which RapidJSON would have rounded into a double - but only
  * where the type of the value is such an integer. The type of every value is followed down from
  * the type of its column, through the elements of arrays, tuples and maps, so that anywhere else -
  * a `Dynamic` or a `JSON` value, even inside a tuple next to a wide integer, or a float written as
  * its digits - the number stays the double RapidJSON would have built: the type of such a value
  * cannot tell the string of a number from a string.
  */
struct WideIntegerPreservingHandler
{
    rapidjson::Document & target;
    /// The type of each column of a positional row.
    const std::vector<DataTypePtr> & column_types;

    /// An array or an object being read, with the type it is a value of: the row itself, an array,
    /// a tuple (an array, or an object when its elements have names), or a map (an object).
    struct Frame
    {
        bool is_row = false;
        DataTypePtr type;
        /// The position of the next value inside it.
        size_t position = 0;
        /// The type of the value of the last key of an object.
        DataTypePtr type_of_key;
    };
    std::vector<Frame> frames;

    static DataTypePtr unwrap(DataTypePtr type)
    {
        return type ? removeLowCardinalityAndNullable(type) : type;
    }

    /// The type of the value that starts now, or nothing when it is not known.
    [[nodiscard]] DataTypePtr expectedType() const
    {
        if (frames.empty())
            return nullptr;
        const auto & frame = frames.back();
        if (frame.is_row)
            return frame.position < column_types.size() ? unwrap(column_types[frame.position]) : nullptr;
        if (!frame.type)
            return nullptr;
        if (const auto * array = typeid_cast<const DataTypeArray *>(frame.type.get()))
            return unwrap(array->getNestedType());
        if (const auto * tuple = typeid_cast<const DataTypeTuple *>(frame.type.get()))
        {
            if (tuple->hasExplicitNames())
                return frame.type_of_key;
            return frame.position < tuple->getElements().size() ? unwrap(tuple->getElement(frame.position)) : nullptr;
        }
        if (typeid_cast<const DataTypeMap *>(frame.type.get()))
            return frame.type_of_key;
        return nullptr;
    }

    /// A value ended: the next one is at the next position of the array or the object it is in.
    bool endValue(bool result)
    {
        if (!frames.empty())
            ++frames.back().position;
        return result;
    }

    bool startContainer(bool is_row)
    {
        Frame frame;
        frame.is_row = is_row;
        if (!is_row)
            frame.type = expectedType();
        frames.push_back(std::move(frame));
        return true;
    }

    bool Null() { return endValue(target.Null()); }
    bool Bool(bool b) { return endValue(target.Bool(b)); }
    bool Int(int i) { return endValue(target.Int(i)); }
    bool Uint(unsigned u) { return endValue(target.Uint(u)); }
    bool Int64(int64_t i) { return endValue(target.Int64(i)); }
    bool Uint64(uint64_t u) { return endValue(target.Uint64(u)); }
    bool Double(double d) { return endValue(target.Double(d)); }
    bool String(const char * str, rapidjson::SizeType length, bool copy) { return endValue(target.String(str, length, copy)); }
    bool StartObject()
    {
        startContainer(/* is_row = */ false);
        return target.StartObject();
    }
    bool Key(const char * str, rapidjson::SizeType length, bool copy)
    {
        auto & frame = frames.back();
        frame.type_of_key = nullptr;
        if (const auto * tuple = typeid_cast<const DataTypeTuple *>(frame.type.get()); tuple && tuple->hasExplicitNames())
        {
            if (auto position = tuple->tryGetPositionByName(std::string_view(str, length)))
                frame.type_of_key = unwrap(tuple->getElement(*position));
        }
        else if (const auto * map = typeid_cast<const DataTypeMap *>(frame.type.get()))
            frame.type_of_key = unwrap(map->getValueType());
        return target.Key(str, length, copy);
    }
    bool EndObject(rapidjson::SizeType member_count)
    {
        frames.pop_back();
        return endValue(target.EndObject(member_count));
    }
    bool StartArray()
    {
        /// The outermost array is the row, whose elements are the columns.
        startContainer(/* is_row = */ frames.empty());
        return target.StartArray();
    }
    bool EndArray(rapidjson::SizeType element_count)
    {
        frames.pop_back();
        return endValue(target.EndArray(element_count));
    }

    bool RawNumber(const char * str, rapidjson::SizeType length, bool copy)
    {
        return endValue(appendNumber(str, length, copy));
    }

    bool appendNumber(const char * str, rapidjson::SizeType length, bool copy)
    {
        const std::string_view text(str, length);
        if (text.find_first_of(".eE") == std::string_view::npos)
        {
            const char * end = str + length;
            if (text.starts_with('-'))
            {
                ::Int64 signed_value = 0;
                if (auto [ptr, error] = std::from_chars(str, end, signed_value); error == std::errc() && ptr == end)
                    return target.Int64(signed_value);
            }
            else
            {
                ::UInt64 unsigned_value = 0;
                if (auto [ptr, error] = std::from_chars(str, end, unsigned_value); error == std::errc() && ptr == end)
                    return target.Uint64(unsigned_value);
            }
            if (auto type = expectedType())
            {
                WhichDataType which(type);
                if (which.isInt128() || which.isUInt128() || which.isInt256() || which.isUInt256())
                    return target.String(str, length, copy);
            }
        }

        rapidjson::Document number;
        if (number.Parse(str, length).HasParseError() || !number.IsNumber())
            return false;
        return target.Double(number.GetDouble());
    }
};

}

namespace
{

/** The milliseconds of a date or a time that a value of a `JSON` column holds, given the text it is
  * written as: `YYYY-MM-DD` for a `Date`, and `YYYY-MM-DDThh:mm:ss[.fraction]Z` for a `DateTime` or
  * a `DateTime64` (`date_time_output_format = 'iso'`, see `MongoProtocol.cpp`). The `JSON` type
  * infers a date from a string of either shape when it stores it, so a string of that shape is
  * never stored as a string, and the text says the type.
  */
std::optional<Int64> tryParseJSONDate(std::string_view text)
{
    auto digits = [&](size_t begin, size_t end)
    {
        for (size_t i = begin; i < end; ++i)
            if (!isNumericASCII(text[i]))
                return false;
        return true;
    };
    if (text.size() < 10 || !digits(0, 4) || text[4] != '-' || !digits(5, 7) || text[7] != '-' || !digits(8, 10))
        return std::nullopt;

    if (text.size() == 10)
    {
        ExtendedDayNum day;
        ReadBufferFromString in(text);
        if (!tryReadDateText(day, in, DateLUT::instance("UTC")) || !in.eof())
            return std::nullopt;
        return static_cast<Int64>(day.toUnderType()) * 86400000;
    }

    if (text.size() < 20 || text[10] != 'T' || !digits(11, 13) || text[13] != ':' || !digits(14, 16) || text[16] != ':'
        || !digits(17, 19) || text.back() != 'Z')
        return std::nullopt;
    UInt32 scale = 0;
    if (text.size() > 20)
    {
        if (text[19] != '.' || text.size() == 21 || text.size() - 21 > 9 || !digits(20, text.size() - 1))
            return std::nullopt;
        scale = static_cast<UInt32>(text.size() - 21);
    }
    else if (text[19] != 'Z')
        return std::nullopt;

    DateTime64 datetime(0);
    ReadBufferFromString in(text);
    if (!tryParseDateTime64BestEffort(datetime, scale, in, DateLUT::instance("UTC"), DateLUT::instance("UTC")) || !in.eof())
        return std::nullopt;
    return dateTime64ToMilliseconds(datetime, scale);
}

/** A value of a `JSON` column that the type of its column says nothing more about: the document
  * that is an element of an `Array(JSON)`, for which `JSONAllPathsWithTypes` reports the type of
  * the array only. Its dates are told by their text (see `tryParseJSONDate`), and everything else
  * is what the JSON says.
  */
void appendJSONValue(bson_t * document, const String & key, const rapidjson::Value & value)
{
    const int key_length = static_cast<int>(key.size());
    if (value.IsString())
    {
        if (auto milliseconds = tryParseJSONDate(std::string_view(value.GetString(), value.GetStringLength())))
        {
            bson_append_date_time(document, key.data(), key_length, *milliseconds);
            return;
        }
    }
    else if (value.IsObject())
    {
        bson_t child;
        bson_append_document_begin(document, key.data(), key_length, &child);
        for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
            appendJSONValue(&child, String(it->name.GetString(), it->name.GetStringLength()), it->value);
        bson_append_document_end(document, &child);
        return;
    }
    else if (value.IsArray())
    {
        bson_t child;
        bson_append_array_begin(document, key.data(), key_length, &child);
        size_t index = 0;
        for (const auto & element : value.GetArray())
            appendJSONValue(&child, std::to_string(index++), element);
        bson_append_array_end(document, &child);
        return;
    }
    appendUntypedValue(document, key, value);
}

}

bool parseResultRow(rapidjson::Document & row, std::string_view line, const std::vector<DataTypePtr> & column_types)
{
    if (std::none_of(column_types.begin(), column_types.end(), [](const auto & type) { return type && hasWideIntegers(type); }))
        return !row.Parse(line.data(), line.size()).HasParseError();

    bool parsed = false;
    auto generator = [&](rapidjson::Document & target)
    {
        WideIntegerPreservingHandler handler{.target = target, .column_types = column_types, .frames = {}};
        rapidjson::MemoryStream stream(line.data(), line.size());
        rapidjson::Reader reader;
        parsed = !reader.Parse<rapidjson::kParseNumbersAsStringsFlag>(stream, handler).IsError();
        return parsed;
    };
    row.Populate(generator);
    return parsed;
}

bool hasWideIntegers(const DataTypePtr & type)
{
    /// `UInt128` and `UInt256` contain the names of their signed counterparts.
    const auto name = type->getName();
    return name.contains("Int128") || name.contains("Int256");
}

void appendTypedValue(bson_t * document, const String & key, const rapidjson::Value & value, const DataTypePtr & type)
{
    const int key_length = static_cast<int>(key.size());

    /// `Nullable` of anything.
    if (value.IsNull())
    {
        bson_append_null(document, key.data(), key_length);
        return;
    }

    /// `Bool` is a numeric type dressed up, so it is told by the value.
    if (value.IsBool())
    {
        bson_append_bool(document, key.data(), key_length, value.GetBool());
        return;
    }

    auto unwrapped = removeLowCardinalityAndNullable(type);
    WhichDataType which(unwrapped);

    if (which.isDateTime64() && value.IsString())
    {
        const auto & datetime_type = assert_cast<const DataTypeDateTime64 &>(*unwrapped);
        DateTime64 datetime(0);
        ReadBufferFromString in(std::string_view(value.GetString(), value.GetStringLength()));
        /// The value is written in UTC with an explicit `Z` (`date_time_output_format = 'iso'`, see
        /// `MongoProtocol.cpp`): the local time of the column's time zone is ambiguous when the
        /// clocks are set back, and would read back as the later of the two instants.
        parseDateTime64BestEffort(datetime, datetime_type.getScale(), in, datetime_type.getTimeZone(), DateLUT::instance("UTC"));
        bson_append_date_time(document, key.data(), key_length, dateTime64ToMilliseconds(datetime, datetime_type.getScale()));
        return;
    }
    if (which.isDateTime() && value.IsString())
    {
        const auto & datetime_type = assert_cast<const DataTypeDateTime &>(*unwrapped);
        time_t datetime = 0;
        ReadBufferFromString in(std::string_view(value.GetString(), value.GetStringLength()));
        parseDateTimeBestEffort(datetime, in, datetime_type.getTimeZone(), DateLUT::instance("UTC"));
        bson_append_date_time(document, key.data(), key_length, static_cast<Int64>(datetime) * 1000);
        return;
    }
    if (which.isDateOrDate32() && value.IsString())
    {
        /// A day number does not depend on a time zone, and BSON has no date without a time,
        /// so a `Date` is the UTC midnight of that day.
        ExtendedDayNum day;
        ReadBufferFromString in(std::string_view(value.GetString(), value.GetStringLength()));
        readDateText(day, in, DateLUT::instance("UTC"));
        bson_append_date_time(document, key.data(), key_length, static_cast<Int64>(day.toUnderType()) * 86400000);
        return;
    }
    if ((which.isInt8() || which.isInt16() || which.isInt32() || which.isUInt8() || which.isUInt16()) && value.IsInt())
    {
        bson_append_int32(document, key.data(), key_length, value.GetInt());
        return;
    }
    if ((which.isInt64() || which.isUInt32()) && value.IsInt64())
    {
        bson_append_int64(document, key.data(), key_length, value.GetInt64());
        return;
    }
    if (which.isUInt64() && value.IsUint64())
    {
        /// `output_format_json_quote_64bit_integers` is pinned to `false` (see `MongoProtocol.cpp`),
        /// so a `UInt64` arrives as a JSON number of up to 20 digits. The ones that fit a signed
        /// 64-bit integer keep the type every other integer column returns as; the larger ones
        /// would lose their low digits as a double, so they go as a decimal128.
        UInt64 unsigned_value = value.GetUint64();
        if (unsigned_value <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            bson_append_int64(document, key.data(), key_length, static_cast<Int64>(unsigned_value));
        else
            appendLargeUInt64(document, key, unsigned_value);
        return;
    }
    if (which.isFloat() && value.IsString())
    {
        /// `output_format_json_quote_denormals` is pinned to `true` (see `MongoProtocol.cpp`), so
        /// `NaN` and the infinities of a float column arrive as strings - the finite values arrive
        /// as JSON numbers - and BSON doubles can hold them.
        std::string_view text(value.GetString(), value.GetStringLength());
        std::optional<double> denormal;
        if (text == "nan")
            denormal = std::numeric_limits<double>::quiet_NaN();
        else if (text == "-nan")
            denormal = -std::numeric_limits<double>::quiet_NaN();
        else if (text == "inf")
            denormal = std::numeric_limits<double>::infinity();
        else if (text == "-inf")
            denormal = -std::numeric_limits<double>::infinity();
        if (denormal)
        {
            bson_append_double(document, key.data(), key_length, *denormal);
            return;
        }
        /// A large float with no fraction is written as its digits - `1e20` as a 21-digit number -
        /// which `parseResultRow` keeps as text in a row that has a wide integer column too.
        Float64 number = 0;
        ReadBufferFromString in(text);
        if (tryReadFloatTextPrecise(number, in) && in.eof())
        {
            bson_append_double(document, key.data(), key_length, number);
            return;
        }
    }
    if ((which.isInt128() || which.isUInt128() || which.isInt256() || which.isUInt256()) && value.IsString())
    {
        /// A value that does not fit 64 bits arrives as the string of its digits (see
        /// `parseResultRow`). BSON has no integer that wide, so it goes as a decimal128 when its
        /// 34 significant digits hold it exactly, and stays the string of its digits otherwise
        /// rather than being rounded.
        std::string_view text(value.GetString(), value.GetStringLength());
        bson_decimal128_t decimal;
        if (text.size() - text.starts_with('-') <= 34 && bson_decimal128_from_string(value.GetString(), &decimal))
            bson_append_decimal128(document, key.data(), key_length, &decimal);
        else
            bson_append_utf8(document, key.data(), key_length, value.GetString(), static_cast<int>(value.GetStringLength()));
        return;
    }
    if (which.isFloat() && value.IsNumber())
    {
        /// A finite float arrives as a JSON number, and a value with no fractional part is written
        /// without a decimal point - `1.0` arrives as `1` - so the type of the column, not the text,
        /// says that it is a BSON double. Otherwise it would fall through and be sent as an integer,
        /// which is a different BSON type than the column holds.
        bson_append_double(document, key.data(), key_length, value.GetDouble());
        return;
    }
    if (which.isDecimal() && value.IsString())
    {
        /// `output_format_json_quote_decimals` is pinned to `true` (see `MongoProtocol.cpp`), so a
        /// decimal arrives as a string with all of its digits and becomes a BSON decimal128, the
        /// type a Mongo client sends as `$numberDecimal`. A value decimal128 cannot hold exactly -
        /// a wide enough `Decimal128` or `Decimal256` - stays a string, because
        /// `bson_decimal128_from_string` would silently round it to 34 significant digits.
        std::string_view text(value.GetString(), value.GetStringLength());
        size_t digits = 0;
        bool seen_nonzero = false;
        for (char c : text)
        {
            if (c < '0' || c > '9')
                continue;
            seen_nonzero |= c != '0';
            digits += seen_nonzero;
        }
        bson_decimal128_t decimal;
        if (digits <= 34 && bson_decimal128_from_string(value.GetString(), &decimal))
        {
            bson_append_decimal128(document, key.data(), key_length, &decimal);
            return;
        }
    }
    if (which.isArray() && value.IsArray())
    {
        const auto & element_type = assert_cast<const DataTypeArray &>(*unwrapped).getNestedType();
        bson_t child;
        bson_append_array_begin(document, key.data(), key_length, &child);
        size_t index = 0;
        for (const auto & element : value.GetArray())
            appendTypedValue(&child, std::to_string(index++), element, element_type);
        bson_append_array_end(document, &child);
        return;
    }
    if (which.isTuple())
    {
        const auto & tuple_type = assert_cast<const DataTypeTuple &>(*unwrapped);
        if (tuple_type.hasExplicitNames() && value.IsObject())
        {
            const auto & names = tuple_type.getElementNames();
            const auto & types = tuple_type.getElements();
            bson_t child;
            bson_append_document_begin(document, key.data(), key_length, &child);
            for (size_t i = 0; i < names.size(); ++i)
            {
                auto it = value.FindMember(names[i].c_str());
                if (it != value.MemberEnd())
                    appendTypedValue(&child, names[i], it->value, types[i]);
            }
            bson_append_document_end(document, &child);
            return;
        }
        if (!tuple_type.hasExplicitNames() && value.IsArray() && value.Size() == tuple_type.getElements().size())
        {
            const auto & types = tuple_type.getElements();
            bson_t child;
            bson_append_array_begin(document, key.data(), key_length, &child);
            for (size_t i = 0; i < types.size(); ++i)
                appendTypedValue(&child, std::to_string(i), value[static_cast<rapidjson::SizeType>(i)], types[i]);
            bson_append_array_end(document, &child);
            return;
        }
    }
    if (which.isObject() && value.IsObject())
    {
        appendJSONValue(document, key, value);
        return;
    }
    if (which.isMap() && value.IsObject())
    {
        const auto & value_type = assert_cast<const DataTypeMap &>(*unwrapped).getValueType();
        bson_t child;
        bson_append_document_begin(document, key.data(), key_length, &child);
        for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
            appendTypedValue(&child, it->name.GetString(), it->value, value_type);
        bson_append_document_end(document, &child);
        return;
    }

    /// Everything else either already is what the JSON says (`String`, `Enum`, `UUID`, a wide
    /// integer that only fits a double), or carries no type information at all (`JSON`, `Dynamic`).
    appendUntypedValue(document, key, value);
}

namespace
{

/** The dotted column names of a result regrouped into the tree of the documents they name:
  * the columns `profile.name` and `profile.age` become one `profile` subtree with the leaves
  * `name` and `age`. The insertion order - the order of the select list - is kept.
  */
struct FieldTree
{
    struct Entry
    {
        String name;
        /// The index of the column when the entry is a leaf, unused otherwise.
        size_t column = 0;
        std::unique_ptr<FieldTree> subtree;
    };
    std::vector<Entry> entries;

    Entry * find(std::string_view name)
    {
        for (auto & entry : entries)
            if (entry.name == name)
                return &entry;
        return nullptr;
    }
};

/// Returns false when the path cannot be added because it conflicts with an existing entry,
/// e.g. the columns `a` and `a.b` in one result.
bool insertColumnPath(FieldTree & tree, std::string_view remaining_path, size_t column)
{
    auto dot = remaining_path.find('.');
    String head(remaining_path.substr(0, dot));

    auto * entry = tree.find(head);
    if (dot == std::string_view::npos)
    {
        if (entry)
            return false;
        tree.entries.push_back({.name = std::move(head), .column = column, .subtree = nullptr});
        return true;
    }

    if (!entry)
    {
        tree.entries.push_back({.name = std::move(head), .column = 0, .subtree = std::make_unique<FieldTree>()});
        entry = &tree.entries.back();
    }
    else if (!entry->subtree)
        return false;

    return insertColumnPath(*entry->subtree, remaining_path.substr(dot + 1), column);
}

/// `row` is one row of a positional row-per-line format, an array holding one value per column
/// in the order of `columns`, which is where a leaf entry's `column` index points.
void appendFieldTree(
    bson_t * document,
    const FieldTree & tree,
    const rapidjson::Value & row,
    const std::vector<std::pair<String, DataTypePtr>> & columns)
{
    for (const auto & entry : tree.entries)
    {
        if (!entry.subtree)
            appendTypedValue(document, entry.name, row[static_cast<rapidjson::SizeType>(entry.column)], columns[entry.column].second);
        else
        {
            bson_t child;
            bson_append_document_begin(document, entry.name.data(), static_cast<int>(entry.name.size()), &child);
            appendFieldTree(&child, *entry.subtree, row, columns);
            bson_append_document_end(document, &child);
        }
    }
}

}

std::vector<std::pair<String, DataTypePtr>> extractResultColumns(const rapidjson::Document & result_json)
{
    auto meta_it = result_json.FindMember("meta");
    if (meta_it == result_json.MemberEnd() || !meta_it->value.IsArray())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The result of the query has no column list");

    std::vector<std::pair<String, DataTypePtr>> columns;
    for (const auto & column : meta_it->value.GetArray())
    {
        if (!column.IsObject())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The column list of the result is malformed");
        auto name_it = column.FindMember("name");
        auto type_it = column.FindMember("type");
        if (name_it == column.MemberEnd() || !name_it->value.IsString() || type_it == column.MemberEnd() || !type_it->value.IsString())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The column list of the result is malformed");
        columns.emplace_back(name_it->value.GetString(), DataTypeFactory::instance().get(type_it->value.GetString()));
    }
    return columns;
}

namespace
{

/// The full reply document around the rows of a cursor. It is also built with no rows at all to
/// measure the envelope, so the size bound of `executeSelectIntoCursor` is checked against the
/// document that is actually sent on the wire.
Document buildCursorReply(const std::vector<Document> & selected, const CollectionRef & collection)
{
    /// `bson_append_array_begin` turns `first_batch` into a writer into `cursor` and
    /// `bson_append_array_end` finishes it, so it must not be allocated separately.
    bson_t cursor;
    bson_init(&cursor);

    {
        static constexpr std::string_view key_identifier = "firstBatch";
        bson_t first_batch;
        bson_append_array_begin(&cursor, key_identifier.data(), static_cast<int>(key_identifier.size()), &first_batch);
        for (size_t i = 0; i < selected.size(); ++i)
        {
            auto key_str = std::to_string(i);
            bson_append_document(&first_batch, key_str.c_str(), static_cast<int>(key_str.size()), selected[i].getBson());
        }
        bson_append_array_end(&cursor, &first_batch);
    }
    BSON_APPEND_INT64(&cursor, "id", 0);
    String namespace_name = collection.database + "." + collection.collection;
    BSON_APPEND_UTF8(&cursor, "ns", namespace_name.c_str());

    bson_t * result_doc = bson_new();
    BSON_APPEND_DOCUMENT(result_doc, "cursor", &cursor);
    BSON_APPEND_DOUBLE(result_doc, "ok", 1.0);
    bson_destroy(&cursor);
    return Document(result_doc);
}

}

namespace
{
/// Owns a `bson_t` while it is being filled, so that it is released if the filling throws.
using BSONHolder = std::unique_ptr<bson_t, decltype(&bson_destroy)>;
}

std::vector<Document> executeSelectIntoCursor(
    const String & sql_query, const CollectionRef & collection, std::shared_ptr<QueryExecutor> executor, bool holds_documents)
{
    /// The reply is one BSON document holding the whole result: the cursor id is always 0,
    /// so there is no `getMore` to continue from, and a result that does not fit into the
    /// `maxBsonObjectSize` advertised by `isMaster` must be rejected rather than sent as an
    /// oversized reply the driver would refuse to read. The bound holds for the document sent
    /// on the wire: besides the row documents themselves, every row costs an element header in
    /// the `firstBatch` array - the type byte and the decimal index as a NUL-terminated key -
    /// and the envelope around the batch is measured by building the reply with no rows. The
    /// query streams its rows into the reply one by one, and the bound is checked on each,
    /// so an oversized result cancels the query rather than being materialized first.
    size_t reply_size = buildCursorReply({}, collection).getBson()->len;

    std::vector<Document> selected;

    std::vector<String> names;
    std::vector<std::pair<String, DataTypePtr>> columns;
    FieldTree tree;
    /// Set once the types of the columns are known, for the rows that follow them.
    std::vector<DataTypePtr> column_types;

    /// Takes the ownership of `row_document`. The `Document` is made before the vector grows, so
    /// the document is released if the growth throws.
    auto append_row_document = [&](BSONHolder row_document)
    {
        bson_t * released = row_document.release();
        selected.push_back(Document(released));

        reply_size += 2 + std::to_string(selected.size() - 1).size() + selected.back().getBson()->len;
        if (reply_size > MAX_BSON_OBJECT_SIZE)
            throw Exception(
                ErrorCodes::LIMIT_EXCEEDED,
                "The result is larger than the largest reply that can be sent ({} bytes). "
                "Ask for less at a time, with a filter, a projection, 'limit' and 'skip'",
                MAX_BSON_OBJECT_SIZE);
    };

    /// The documents of a collection are read back as one JSON object per line, whose members
    /// already carry their names; a typed result is read as one array per line, positional,
    /// preceded by a line of names and a line of types that plays the part the `meta` of a
    /// `FORMAT JSON` result used to: the type of a column restores the BSON type its JSON text
    /// does not carry (see `appendTypedValue`).
    auto on_row = [&](std::string_view line)
    {
        rapidjson::Document json;
        if (!parseResultRow(json, line, column_types))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Can not parse the result of the query");

        if (holds_documents)
        {
            if (!json.IsObject())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "A row of the result is not a document");

            BSONHolder row_document(bson_new(), &bson_destroy);
            bson_t * row = row_document.get();
            appendDocumentOfRow(row, json);
            append_row_document(std::move(row_document));
            return;
        }

        if (!json.IsArray())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A row of the result is malformed");

        if (names.empty())
        {
            for (const auto & name : json.GetArray())
            {
                if (!name.IsString())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The column list of the result is malformed");
                names.emplace_back(name.GetString());
            }
            if (names.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The result of the query has no column list");
            return;
        }

        if (columns.empty())
        {
            if (json.Size() != names.size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The column list of the result is malformed");
            for (size_t i = 0; i < names.size(); ++i)
            {
                const auto & type = json[static_cast<rapidjson::SizeType>(i)];
                if (!type.IsString())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The column list of the result is malformed");
                columns.emplace_back(names[i], DataTypeFactory::instance().get(type.GetString()));
                column_types.push_back(columns.back().second);
            }

            /// A conflict - the columns `a` and `a.b` in one result - keeps the dotted names of both as
            /// the literal keys they always were, rather than dropping a column. Both sides of it are
            /// found before anything is inserted, so that the reply does not depend on the order of the
            /// select list: inserting `a.b` first and then meeting `a` would otherwise leave a subtree
            /// `a` next to a literal `a`, two members of one name in one document.
            std::unordered_set<std::string_view> column_names;
            for (const auto & column : columns)
                column_names.insert(column.first);

            auto is_conflicting = [&](const String & name)
            {
                for (size_t dot = name.find('.'); dot != String::npos; dot = name.find('.', dot + 1))
                    if (column_names.contains(std::string_view(name).substr(0, dot)))
                        return true;
                for (const auto & other : columns)
                    if (other.first.size() > name.size() && other.first.starts_with(name) && other.first[name.size()] == '.')
                        return true;
                return false;
            };

            for (size_t i = 0; i < columns.size(); ++i)
            {
                /// A column name that repeats in the result conflicts with itself only in the tree,
                /// and is kept as the literal key it was as well.
                if (is_conflicting(columns[i].first) || !insertColumnPath(tree, columns[i].first, i))
                    tree.entries.push_back({.name = columns[i].first, .column = i, .subtree = nullptr});
            }
            return;
        }

        if (json.Size() != columns.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A row of the result is malformed");

        BSONHolder row_document(bson_new(), &bson_destroy);
        bson_t * row = row_document.get();
        appendFieldTree(row, tree, json, columns);
        append_row_document(std::move(row_document));
    };

    executor->executeStreaming(
        sql_query + (holds_documents ? " FORMAT JSONEachRow" : " FORMAT JSONCompactEachRowWithNamesAndTypes"), on_row);

    auto reply = buildCursorReply(selected, collection);
    chassert(reply.getBson()->len == reply_size);

    std::vector<Document> result;
    result.emplace_back(std::move(reply));
    return result;
}

std::vector<Document> makeEmptyCursorReply(const CollectionRef & collection)
{
    std::vector<Document> result;
    result.emplace_back(buildCursorReply({}, collection));
    return result;
}

String modifyFilter(const String & json)
{
    rapidjson::Document doc;
    doc.Parse(json.c_str());

    if (doc.HasParseError())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect json in filter");
    }

    validateFilterFields(doc);

    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    doc.Accept(writer);

    String result = buffer.GetString();
    return result;
}

/// Rewrites the filter of every `$match` stage of the pipeline through the same normalization as
/// the filter of a `find`, including the pipelines nested inside a `$unionWith`.
static void normalizeMatchStages(rapidjson::Value & pipeline, rapidjson::Document::AllocatorType & allocator)
{
    if (!pipeline.IsArray())
        return;

    for (auto & stage : pipeline.GetArray())
    {
        if (!stage.IsObject())
            continue;

        if (auto match_it = stage.FindMember("$match"); match_it != stage.MemberEnd() && match_it->value.IsObject())
        {
            String serialized_match;
            {
                rapidjson::StringBuffer buffer;
                rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
                match_it->value.Accept(writer);
                serialized_match = buffer.GetString();
            }

            rapidjson::Document modified;
            if (modified.Parse(modifyFilter(serialized_match).c_str()).HasParseError())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Can not parse the normalized filter of a '$match' stage");
            match_it->value.CopyFrom(modified, allocator);
        }

        if (auto union_it = stage.FindMember("$unionWith"); union_it != stage.MemberEnd() && union_it->value.IsObject())
        {
            if (auto nested_it = union_it->value.FindMember("pipeline"); nested_it != union_it->value.MemberEnd())
                normalizeMatchStages(nested_it->value, allocator);
        }
    }
}

String serializePipeline(const rapidjson::Value & pipeline)
{
    /// The pipeline is copied so that only the `$match` filters are rewritten: everywhere else in
    /// a pipeline a nested document is a value, not a set of paths.
    rapidjson::Document normalized;
    auto & allocator = normalized.GetAllocator();
    normalized.CopyFrom(pipeline, allocator);

    normalizeMatchStages(normalized, allocator);

    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    normalized.Accept(writer);
    return buffer.GetString();
}

std::optional<Int64> getWholeNumberOption(const rapidjson::Value & json, const char * name, const char * command)
{
    auto it = json.FindMember(name);
    if (it == json.MemberEnd() || it->value.IsNull())
        return std::nullopt;

    if (!it->value.IsNumber())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The '{}' of a '{}' command must be a number", name, command);

    if (it->value.IsDouble())
    {
        const double value = it->value.GetDouble();
        /// The bound excludes 2^63 itself: it is representable as a double but not as an `Int64`.
        if (value != std::trunc(value) || value < -9223372036854775808.0 || value >= 9223372036854775808.0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The '{}' of a '{}' command must be a whole number", name, command);
        return static_cast<Int64>(value);
    }

    if (it->value.IsUint64() && it->value.GetUint64() > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The '{}' of a '{}' command is too large", name, command);

    return it->value.GetInt64();
}

String CollectionRef::getQualifiedName() const
{
    return backQuoteIfNeed(database) + "." + backQuoteIfNeed(collection);
}

CollectionRef getCollectionRef(const Document & command, const String & command_name)
{
    auto json = command.getRapidJSONRepresentation();

    auto collection_it = json.FindMember(command_name.c_str());
    if (collection_it == json.MemberEnd() || !collection_it->value.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mongo command '{}' does not contain a collection name", command_name);

    /// Every command sent over `OP_MSG` carries the database it applies to in `$db`.
    auto database_it = json.FindMember("$db");
    if (database_it == json.MemberEnd() || !database_it->value.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mongo command '{}' does not contain the '$db' database name", command_name);

    /// The length is taken from the value, not from the terminating zero: a BSON string may contain a
    /// zero byte, and cutting the name there would address another collection, which the check of
    /// the characters below would not see.
    CollectionRef result{
        .database = String(database_it->value.GetString(), database_it->value.GetStringLength()),
        .collection = String(collection_it->value.GetString(), collection_it->value.GetStringLength())};

    if (result.database.empty() || result.collection.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Empty Mongo database or collection name in the command '{}': '{}.{}'",
            command_name,
            result.database,
            result.collection);

    /// Handlers build a query in the Mongo dialect, where a collection is addressed as
    /// `<database>.<collection>`. Restricting the names to word characters keeps that text
    /// unambiguous and makes it impossible for a name to change the meaning of the query.
    auto validate = [](const String & name)
    {
        for (char c : name)
            if (!isWordCharASCII(c) && c != '-')
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Mongo database and collection names must consist of letters, digits, '_' and '-', got '{}'",
                    name);
    };
    validate(result.database);
    validate(result.collection);

    return result;
}

/// The database of a command that applies to the whole database rather than to a collection.
String getDatabaseName(const Document & command, const String & command_name)
{
    auto json = command.getRapidJSONRepresentation();
    auto database_it = json.FindMember("$db");
    if (database_it == json.MemberEnd() || !database_it->value.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mongo command '{}' does not contain the '$db' database name", command_name);

    /// Up to the length of the value: a zero byte in it must reach the check of the characters below.
    String database(database_it->value.GetString(), database_it->value.GetStringLength());
    if (database.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty Mongo database name in the command '{}'", command_name);
    for (char symbol : database)
        if (!isWordCharASCII(symbol) && symbol != '-')
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid Mongo database name '{}'", database);
    return database;
}

bool objectExists(std::shared_ptr<QueryExecutor> executor, const String & object_kind, const String & name)
{
    /** `EXISTS TABLE` also answers `0` when the database itself is absent.
      *
      * It is checked against `SHOW TABLES` on that one table, which every user who can do anything
      * with the table already has: a grant of any table or column privilege on it - `SELECT`,
      * `INSERT`, `ALTER UPDATE`, `CREATE TABLE` - implies `SHOW TABLES` on the same table, and
      * implies `SHOW DATABASES` on its database (see `addImplicitAccessRights` in
      * `ContextAccess.cpp`), so the probe needs no privilege beyond the command it precedes.
      */
    auto output = executor->execute(fmt::format("EXISTS {} {}", object_kind, name));

    /// A test drops the object here, between the probe and the statement the probe precedes.
    FailPointInjection::pauseFailPoint(FailPoints::mongo_pause_after_namespace_probe);

    return !output.empty() && output[0] == '1';
}

static bool isMissingNamespaceError(const Exception & e)
{
    return e.code() == ErrorCodes::UNKNOWN_TABLE || e.code() == ErrorCodes::UNKNOWN_DATABASE;
}

bool failedOnMissingCollection(const Exception & e, std::shared_ptr<QueryExecutor> executor, const CollectionRef & collection)
{
    return isMissingNamespaceError(e) && !objectExists(executor, "TABLE", collection.getQualifiedName());
}

bool failedOnMissingDatabase(const Exception & e, std::shared_ptr<QueryExecutor> executor, const String & database)
{
    return isMissingNamespaceError(e) && !objectExists(executor, "DATABASE", backQuoteIfNeed(database));
}

Header makeResponseHeader(Header request_header, Int32 message_size, Int32 response_id)
{
    Header result;
    result.message_length = message_size;
    result.operation_code = static_cast<Int32>(OperationCode::OP_REPLY);
    result.response_to = request_header.request_id;
    result.request_id = response_id;
    return result;
}

namespace
{

/// The field of a write command that holds its statements, and the only identifier a document
/// sequence of that command may carry.
std::string_view statementsFieldOfCommand(const String & command)
{
    if (command == "insert")
        return "documents";
    if (command == "update")
        return "updates";
    if (command == "delete")
        return "deletes";
    return {};
}

/** The sections of a message as the handlers read them: the command body first, then - for a
  * write command - one document sequence with its statements.
  *
  * `OP_MSG` lets a client send the statements of a write either as a document sequence named
  * after the field or as an array field of the body itself, and both mean the same command. The
  * handlers read the sequence, so a body array is turned into one. A sequence that names another
  * field than the one of the command, a second body, or the same field sent both ways, are
  * refused: executing such a message would run statements the command does not name.
  */
std::vector<OpMessageSection> normalizeMessageSections(const std::vector<OpMessageSection> & sections, const String & command)
{
    const auto statements_field = statementsFieldOfCommand(command);

    std::vector<OpMessageSection> result;
    result.push_back(sections[0]);

    std::optional<OpMessageSection> sequence;
    for (size_t i = 1; i < sections.size(); ++i)
    {
        const auto & section = sections[i];
        if (section.kind == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A Mongo message holds more than one command body");
        if (statements_field.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The '{}' command takes no document sequence, but the message holds one named '{}'",
                command,
                section.identifier);
        if (section.identifier != statements_field)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The document sequence of the '{}' command must be named '{}', not '{}'",
                command,
                statements_field,
                section.identifier);
        if (sequence)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A Mongo message holds more than one document sequence named '{}'", statements_field);
        sequence.emplace(section);
    }

    if (!statements_field.empty())
    {
        bson_iter_t iter;
        bool body_has_field = bson_iter_init_find(&iter, sections[0].documents[0].getBson(), String(statements_field).c_str());
        if (body_has_field && sequence)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The '{}' of the '{}' command is sent both in the command body and as a document sequence",
                statements_field,
                command);

        if (body_has_field)
        {
            if (!BSON_ITER_HOLDS_ARRAY(&iter))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The '{}' of the '{}' command must be an array", statements_field, command);

            std::vector<Document> statements;
            bson_iter_t element;
            if (!bson_iter_recurse(&iter, &element))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The '{}' of the '{}' command is not a valid array", statements_field, command);
            while (bson_iter_next(&element))
            {
                if (statements.size() >= MAX_WRITE_BATCH_SIZE)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The '{}' of the '{}' command has more than {} statements, which is the 'maxWriteBatchSize' of this server",
                        statements_field,
                        command,
                        MAX_WRITE_BATCH_SIZE);
                if (!BSON_ITER_HOLDS_DOCUMENT(&element))
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS, "An element of the '{}' of the '{}' command must be a document", statements_field, command);
                uint32_t length = 0;
                const uint8_t * data = nullptr;
                bson_iter_document(&element, &length, &data);
                bson_t * statement = bson_new_from_data(data, length);
                if (!statement)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS, "An element of the '{}' of the '{}' command is not a valid document", statements_field, command);
                statements.emplace_back(statement);
            }
            sequence.emplace(/* kind_= */ UInt8(1), statements);
            sequence->identifier = String(statements_field);
        }
    }

    if (sequence)
        result.push_back(std::move(*sequence));
    return result;
}

}

std::vector<Document> runMessageRequest(const std::vector<OpMessageSection> & sections, std::shared_ptr<QueryExecutor> executor)
{
    if (sections.empty() || sections[0].kind != 0 || sections[0].documents.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mongo message does not start with a command document");

    auto keys = sections[0].documents[0].getDocumentKeys();
    if (keys.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mongo command document is empty");

    const auto & command = keys[0];
    auto handler = HandlerRegitstry().getHandler(command);
    if (!handler)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Command {} is not supported yet.", command);

    /** Before `saslStart` succeeds, only the commands of the handshake and those that report the
      * state of the connection are answered: none of them runs a query. Every other command runs
      * one, and a query context can only be made for an authenticated session, so without this
      * check it would fail with an internal error instead of saying that the client has to
      * authenticate first.
      */
    static const std::unordered_set<String> commands_before_authentication{
        "hello", "isMaster", "ismaster", "saslStart", "ping", "buildInfo", "buildinfo",
        "connectionStatus", "endSessions", "getFreeMonitoringStatus"};
    if (!commands_before_authentication.contains(command) && executor->getAuthenticatedUserName().empty())
        throw Exception(ErrorCodes::ACCESS_DENIED, "Command '{}' requires authentication", command);

    return handler->handle(normalizeMessageSections(sections, command), executor);
}

std::vector<Document> runQueryRequst(const String & full_collection_name, const Document & query, std::shared_ptr<QueryExecutor> executor)
{
    /// Drivers use the legacy `OP_QUERY` only for the first handshake of a connection. Anything
    /// else sent over it would be ignored, so it is an error rather than a successful handshake.
    if (!full_collection_name.ends_with(".$cmd"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Only commands are supported over OP_QUERY, got the namespace '{}'", full_collection_name);

    auto keys = query.getDocumentKeys();
    if (keys.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mongo command document is empty");

    String command = keys[0];
    /// A driver may wrap the command into `$query`, next to `$readPreference`.
    if (command == "$query")
    {
        auto json = query.getRapidJSONRepresentation();
        const auto & wrapped = json.FindMember("$query")->value;
        if (!wrapped.IsObject() || wrapped.MemberBegin() == wrapped.MemberEnd())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The '$query' of an OP_QUERY command must be a non-empty document");
        command = String(wrapped.MemberBegin()->name.GetString(), wrapped.MemberBegin()->name.GetStringLength());
    }

    if (command != "isMaster" && command != "ismaster" && command != "hello")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Only the handshake commands are supported over OP_QUERY, got '{}'", command);

    auto handler = IsMasterHandler();
    return handler.handle({}, executor);
}


/// A write has at most `MAX_WRITE_BATCH_SIZE` statements, and the element of each costs a few dozen
/// bytes besides its message, so the messages may take what remains of a reply with some room.
static constexpr size_t MAX_WRITE_ERROR_MESSAGE_BYTES = 1024;
static constexpr size_t MAX_WRITE_ERRORS_MESSAGE_BYTES = 4 * 1024 * 1024;
/// The message of an error that fails the whole command.
static constexpr size_t MAX_ERROR_RESPONSE_MESSAGE_BYTES = 64 * 1024;

String truncateErrorMessage(const String & message, size_t max_bytes)
{
    if (message.size() <= max_bytes)
        return message;

    static constexpr std::string_view ellipsis = "...";
    size_t length = max_bytes > ellipsis.size() ? max_bytes - ellipsis.size() : 0;
    /// Do not cut a multi-byte character: back off over its continuation bytes to its first byte.
    while (length > 0 && (static_cast<UInt8>(message[length]) & 0xC0) == 0x80)
        --length;
    return message.substr(0, length) + String(ellipsis);
}

void appendWriteError(bson_t * write_errors, size_t error_number, size_t statement_index, const Exception & e, size_t & message_bytes)
{
    String message;
    if (message_bytes < MAX_WRITE_ERRORS_MESSAGE_BYTES)
    {
        message = truncateErrorMessage(e.message(), MAX_WRITE_ERROR_MESSAGE_BYTES);
        message_bytes += message.size();
    }
    else
        message = fmt::format("The message of the error is omitted to keep the reply under {} bytes", MAX_BSON_OBJECT_SIZE);

    bson_t write_error;
    const auto error_key = std::to_string(error_number);
    bson_append_document_begin(write_errors, error_key.data(), static_cast<int>(error_key.size()), &write_error);
    BSON_APPEND_INT32(&write_error, "index", static_cast<Int32>(statement_index));
    BSON_APPEND_INT32(&write_error, "code", e.code());
    bson_append_utf8(&write_error, "errmsg", -1, message.data(), static_cast<int>(message.size()));
    bson_append_document_end(write_errors, &write_error);
}

namespace
{

/// Turns the current exception into the `{"errmsg": ..., "ok": 0}` document Mongo clients expect.
std::vector<Document> makeErrorResponse()
{
    bson_t * bson_doc = bson_new();

    const String message = truncateErrorMessage(getCurrentExceptionMessage(false), MAX_ERROR_RESPONSE_MESSAGE_BYTES);
    bson_append_utf8(bson_doc, "errmsg", -1, message.data(), static_cast<int>(message.size()));
    BSON_APPEND_DOUBLE(bson_doc, "ok", 0.0);

    std::vector<Document> result;
    result.push_back(Document(bson_doc));
    return result;
}

}

void handle(
    const Header & header, ReadBuffer & payload, std::shared_ptr<MessageTransport> transport, std::shared_ptr<QueryExecutor> executor)
{
    auto op_code = static_cast<OperationCode>(header.operation_code);
    switch (op_code)
    {
        case OperationCode::OP_MSG: {
            OpMessage request;
            request.deserialize(payload);

            std::vector<Document> response_doc;
            try
            {
                response_doc = runMessageRequest(request.sections, executor);
            }
            catch (...)
            {
                tryLogCurrentException("MongoProtocol", "Failed to execute an OP_MSG command");
                response_doc = makeErrorResponse();
            }
            /// The reply carries no flags of its own. Echoing the flags of the request would
            /// promise the client a checksum we do not write, or a message we do not send.
            auto response = OpMessage(/* flags_= */ 0, /* kind_= */ 0, response_doc);
            auto response_header = makeResponseHeader(header, response.size(), transport->getNextResponseId());
            response_header.operation_code = static_cast<Int32>(OperationCode::OP_MSG);
            response.header = response_header;

            transport->send(response, true);
            break;
        }
        case OperationCode::OP_QUERY: {
            OpQuery request;
            request.deserialize(payload);

            std::vector<Document> response_doc;
            try
            {
                response_doc = runQueryRequst(request.full_collection_name, request.query, executor);
            }
            catch (...)
            {
                tryLogCurrentException("MongoProtocol", "Failed to execute an OP_QUERY command");
                response_doc = makeErrorResponse();
            }
            auto response = OpQuery(std::move(response_doc[0]));
            auto response_header = makeResponseHeader(header, response.size(), transport->getNextResponseId());
            response.header = response_header;

            transport->send(response, true);
            break;
        }
        default:
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not supported operation code {}", header.operation_code);
    }
}

}
