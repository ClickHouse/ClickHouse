#include "config.h"

#if USE_MONGODB
#include <Processors/Sources/MongoDBSource.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/Serializations/SerializationDecimal.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/assert_cast.h>
#include <Common/Base64.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <base/TypeName.h>
#include <base/range.h>

#include <cmath>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
extern const int TYPE_MISMATCH;
extern const int NOT_IMPLEMENTED;
extern const int TOO_DEEP_RECURSION;
extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

namespace
{

/// MongoDB itself does not store documents that are nested deeper than 100 levels.
/// The limit keeps the recursion shallow whatever a server sends.
constexpr size_t max_nesting_depth = 200;

/// A number whose text is already a valid JSON number.
class JSONNumberText : public JSONBuilder::IItem
{
public:
    explicit JSONNumberText(String text_) : text(std::move(text_)) { }
    void format(const JSONBuilder::FormatSettings &, JSONBuilder::FormatContext & context) override { writeString(text, context.out); }

private:
    String text;
};

JSONBuilder::ItemPtr elementAsJSON(const BSON::Element & value, size_t depth = 0)
{
    if (depth > max_nesting_depth)
        throw Exception(ErrorCodes::TOO_DEEP_RECURSION, "A MongoDB document is nested deeper than {} levels", max_nesting_depth);

    auto document_as_json = [depth](const BSON::DocumentView & document)
    {
        auto map = std::make_unique<JSONBuilder::JSONMap>();
        for (const auto & elem : document)
            map->add(String(elem.name()), elementAsJSON(elem, depth + 1));
        return map;
    };

    switch (value.type())
    {
        case BSONType::STRING:
            return std::make_unique<JSONBuilder::JSONString>(value.getString());
        case BSONType::SYMBOL:
            return std::make_unique<JSONBuilder::JSONString>(value.getSymbol());
        case BSONType::OBJECT_ID:
            return std::make_unique<JSONBuilder::JSONString>(value.getObjectId().toString());
        case BSONType::BINARY:
            return std::make_unique<JSONBuilder::JSONString>(base64Encode(String(value.getBinary().data)));
        case BSONType::BOOL:
            return std::make_unique<JSONBuilder::JSONBool>(value.getBool());
        case BSONType::INT32:
            return std::make_unique<JSONBuilder::JSONNumber<Int32>>(value.getInt32());
        case BSONType::INT64:
            return std::make_unique<JSONBuilder::JSONNumber<Int64>>(value.getInt64());
        case BSONType::DOUBLE:
            return std::make_unique<JSONBuilder::JSONNumber<Float64>>(value.getDouble());
        case BSONType::DECIMAL128:
        {
            String text = value.getDecimal128().toString();
            /// The JSON parsers of ClickHouse refuse a number that `Float64` cannot hold, `NaN` and `Infinity`.
            if (!std::isfinite(parse<Float64>(text)))
                return std::make_unique<JSONBuilder::JSONString>(text);
            return std::make_unique<JSONNumberText>(std::move(text));
        }
        case BSONType::DATETIME:
            return std::make_unique<JSONBuilder::JSONString>(DateLUT::instance().timeToString(value.getDateTime() / 1000));
        case BSONType::TIMESTAMP:
            return std::make_unique<JSONBuilder::JSONString>(DateLUT::instance().timeToString(value.getTimestamp().seconds));
        case BSONType::DOCUMENT:
            return document_as_json(value.getDocument());
        case BSONType::ARRAY:
        {
            auto arr = std::make_unique<JSONBuilder::JSONArray>();
            for (const auto & elem : value.getArray())
                arr->add(elementAsJSON(elem, depth + 1));
            return arr;
        }
        case BSONType::REGEXP:
        {
            const auto regex = value.getRegex();
            auto doc = std::make_unique<JSONBuilder::JSONMap>();
            doc->add(String(regex.pattern), String(regex.options));
            return doc;
        }
        case BSONType::DB_POINTER:
        {
            const auto pointer = value.getDBPointer();
            auto doc = std::make_unique<JSONBuilder::JSONMap>();
            doc->add(pointer.id.toString(), String(pointer.collection));
            return doc;
        }
        case BSONType::JAVA_SCRIPT_CODE:
            return std::make_unique<JSONBuilder::JSONString>(value.getJavaScriptCode());
        /// The names of the MongoDB Extended JSON.
        case BSONType::JAVA_SCRIPT_CODE_W_SCOPE:
        {
            const auto [code, scope] = value.getJavaScriptCodeWithScope();
            auto doc = std::make_unique<JSONBuilder::JSONMap>();
            doc->add("$code", code);
            doc->add("$scope", document_as_json(scope));
            return doc;
        }
        case BSONType::MIN_KEY:
        case BSONType::MAX_KEY:
        {
            auto doc = std::make_unique<JSONBuilder::JSONMap>();
            doc->add(value.type() == BSONType::MIN_KEY ? "$minKey" : "$maxKey", 1);
            return doc;
        }
        case BSONType::UNDEFINED:
        case BSONType::NULL_VALUE:
            return std::make_unique<JSONBuilder::JSONNull>();
    }

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Serialization BSON type '{}' is not supported", getBSONTypeName(value.type()));
}

String elementAsString(const BSON::Element & value, const JSONBuilder::FormatSettings & json_format_settings)
{
    switch (value.type())
    {
        case BSONType::STRING:
            return String(value.getString());
        case BSONType::OBJECT_ID:
            return value.getObjectId().toString();
        case BSONType::BINARY:
            return String(value.getBinary().data);
        case BSONType::BOOL:
            return value.getBool() ? "true" : "false";
        case BSONType::INT32:
            return std::to_string(static_cast<Int64>(value.getInt32()));
        case BSONType::INT64:
            return std::to_string(value.getInt64());
        case BSONType::DOUBLE:
            return std::to_string(value.getDouble());
        case BSONType::DECIMAL128:
            return value.getDecimal128().toString();
        case BSONType::DATETIME:
            return DateLUT::instance().timeToString(value.getDateTime() / 1000);
        case BSONType::TIMESTAMP:
            return DateLUT::instance().timeToString(value.getTimestamp().seconds);
        case BSONType::JAVA_SCRIPT_CODE:
            return String(value.getJavaScriptCode());
        /// MongoDB's documents and arrays may not have strict types or be nested, so the most optimal solution is store their JSON representations.
        /// The MongoDB Extended JSON would give something like "'number': {'$numberInt': '321'}", this is why the plain JSON is built here.
        case BSONType::DOCUMENT:
        case BSONType::ARRAY:
        case BSONType::REGEXP:
        case BSONType::DB_POINTER:
        case BSONType::SYMBOL:
        case BSONType::JAVA_SCRIPT_CODE_W_SCOPE:
        case BSONType::MIN_KEY:
        case BSONType::MAX_KEY:
        {
            WriteBufferFromOwnString buf;
            auto format_context = JSONBuilder::FormatContext{.out = buf};
            elementAsJSON(value)->format(json_format_settings, format_context);
            return buf.str();
        }
        case BSONType::UNDEFINED:
            return "undefined";
        case BSONType::NULL_VALUE:
            return "null";
    }

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "BSON type {} is unserializable.", getBSONTypeName(value.type()));
}

template <typename T>
T elementAsNumber(const BSON::Element & value, const String & name)
{
    switch (value.type())
    {
        case BSONType::BOOL:
            return static_cast<T>(value.getBool());
        case BSONType::INT32:
            return static_cast<T>(value.getInt32());
        case BSONType::INT64:
            return static_cast<T>(value.getInt64());
        case BSONType::DOUBLE:
        {
            const Float64 number = value.getDouble();
            /// The conversion to an integer that cannot hold the value is undefined for the native integers and
            /// gives an arbitrary value for the wide ones, so it is refused. The fraction is dropped, as it always was.
            /// The bounds are powers of two, which `Float64` has exactly: the upper one is the first number that does not fit.
            if constexpr (is_integer<T>)
            {
                const Float64 upper_bound = std::ldexp(1.0, std::numeric_limits<T>::digits);
                const Float64 lower_bound = is_signed_v<T> ? -upper_bound : 0.0;
                const Float64 truncated = std::trunc(number);
                if (!(truncated >= lower_bound && truncated < upper_bound))
                    throw Exception(
                        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "The value {} cannot be converted to the type {} of the column {}", number, TypeName<T>, name);
            }
            return static_cast<T>(number);
        }
        case BSONType::STRING:
            return parse<T>(value.getString());
        case BSONType::DECIMAL128:
            if constexpr (is_floating_point<T>)
                return parse<T>(value.getDecimal128().toString());
            [[fallthrough]];
        default:
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Type mismatch, {} cannot be converted to number for column {}.",
                getBSONTypeName(value.type()),
                name);
    }
}

/// The digits below the scale are dropped, and a value that does not fit the precision is refused.
template <typename T>
T elementAsDecimal(const BSON::Element & value, const DataTypePtr & type, const String & name)
{
    String text;
    switch (value.type())
    {
        case BSONType::BOOL:
            text = value.getBool() ? "1" : "0";
            break;
        case BSONType::INT32:
            text = toString(value.getInt32());
            break;
        case BSONType::INT64:
            text = toString(value.getInt64());
            break;
        case BSONType::DOUBLE:
            text = toString(value.getDouble());
            break;
        case BSONType::DECIMAL128:
            text = value.getDecimal128().toString();
            break;
        case BSONType::STRING:
            text = value.getString();
            break;
        default:
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Type mismatch, {} cannot be converted to number for column {}.",
                getBSONTypeName(value.type()),
                name);
    }

    /// The parser of decimals takes a text without digits and a text with several points, and it refuses a zero with a large exponent.
    Float64 number = 0;
    const bool is_number = tryParse(number, text);
    if (is_number && number == 0)
        return T(0);

    T result{};
    ReadBufferFromString buf(text);
    if (!is_number || !SerializationDecimal<T>::tryReadText(result, buf, getDecimalPrecision(*type), getDecimalScale(*type)) || !buf.eof())
        throw Exception(
            ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
            "The value {} cannot be converted to the type {} of the column {}", text, type->getName(), name);
    return result;
}

Int64 elementAsDateTime(const BSON::Element & value, const String & name)
{
    if (value.type() != BSONType::DATETIME)
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Type mismatch, expected date, got {} for column {}", getBSONTypeName(value.type()), name);
    return value.getDateTime();
}

/// BSON dates are milliseconds since the epoch.
constexpr UInt32 bson_datetime_scale = 3;

DateTime64 elementAsDateTime64(const BSON::Element & value, UInt32 scale, const String & name)
{
    const DateTime64 milliseconds = elementAsDateTime(value, name);
    DateTime64 result;
    if (!tryConvertDecimals<DataTypeDateTime64, DataTypeDateTime64>(milliseconds, bson_datetime_scale, scale, result))
        throw Exception(
            ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
            "The date {} (milliseconds since the epoch) cannot be converted to the type DateTime64({}) of the column {}",
            milliseconds.value, scale, name);
    return result;
}

UUID elementAsUUID(const BSON::Element & value, const String & name)
{
    if (value.type() != BSONType::BINARY)
        throw Exception(
            ErrorCodes::TYPE_MISMATCH, "Type mismatch, expected uuid(binary subtype 4), got {} for column {}", getBSONTypeName(value.type()), name);

    const auto binary = value.getBinary();
    if (binary.subtype != static_cast<UInt8>(BSONBinarySubtype::UUID) || binary.data.size() != 16)
        throw Exception(
            ErrorCodes::TYPE_MISMATCH, "Binary of subtype {} and size {} cannot be parsed to UUID for column {}",
            static_cast<UInt32>(binary.subtype), binary.data.size(), name);

    UInt128 uuid_number;
    ReadBufferFromMemory buf(binary.data.data(), binary.data.size());
    readBinaryBigEndian(uuid_number.items[0], buf);
    readBinaryBigEndian(uuid_number.items[1], buf);
    return UUID(uuid_number);
}

Array elementAsArray(
    size_t dimensions,
    const BSON::DocumentView & array,
    const DataTypePtr & type,
    const Field & default_value,
    const String & name,
    const JSONBuilder::FormatSettings & json_format_settings)
{
    Array arr;
    if (dimensions > 0)
    {
        --dimensions;
        for (const auto & elem : array)
        {
            if (elem.type() != BSONType::ARRAY)
                throw Exception(ErrorCodes::TYPE_MISMATCH, "Array {} have less dimensions then defined in the schema.", name);

            arr.emplace_back(elementAsArray(dimensions, elem.getArray(), type, default_value, name, json_format_settings));
        }
        return arr;
    }

    for (const auto & value : array)
    {
        if (value.type() == BSONType::NULL_VALUE)
        {
            arr.emplace_back(default_value);
            continue;
        }

        switch (type->getTypeId())
        {
            case TypeIndex::Int8:
                arr.emplace_back(elementAsNumber<Int8>(value, name));
                break;
            case TypeIndex::UInt8:
                arr.emplace_back(elementAsNumber<UInt8>(value, name));
                break;
            case TypeIndex::Int16:
                arr.emplace_back(elementAsNumber<Int16>(value, name));
                break;
            case TypeIndex::UInt16:
                arr.emplace_back(elementAsNumber<UInt16>(value, name));
                break;
            case TypeIndex::Int32:
                arr.emplace_back(elementAsNumber<Int32>(value, name));
                break;
            case TypeIndex::UInt32:
                arr.emplace_back(elementAsNumber<UInt32>(value, name));
                break;
            case TypeIndex::Int64:
                arr.emplace_back(elementAsNumber<Int64>(value, name));
                break;
            case TypeIndex::UInt64:
                arr.emplace_back(elementAsNumber<UInt64>(value, name));
                break;
            case TypeIndex::Int128:
                arr.emplace_back(elementAsNumber<Int128>(value, name));
                break;
            case TypeIndex::UInt128:
                arr.emplace_back(elementAsNumber<UInt128>(value, name));
                break;
            case TypeIndex::Int256:
                arr.emplace_back(elementAsNumber<Int256>(value, name));
                break;
            case TypeIndex::UInt256:
                arr.emplace_back(elementAsNumber<UInt256>(value, name));
                break;
            case TypeIndex::Int512:
                arr.emplace_back(elementAsNumber<Int512>(value, name));
                break;
            case TypeIndex::UInt512:
                arr.emplace_back(elementAsNumber<UInt512>(value, name));
                break;
            case TypeIndex::Float32:
                arr.emplace_back(elementAsNumber<Float32>(value, name));
                break;
            case TypeIndex::Float64:
                arr.emplace_back(elementAsNumber<Float64>(value, name));
                break;
            case TypeIndex::Decimal32:
                arr.emplace_back(DecimalField<Decimal32>(elementAsDecimal<Decimal32>(value, type, name), getDecimalScale(*type)));
                break;
            case TypeIndex::Decimal64:
                arr.emplace_back(DecimalField<Decimal64>(elementAsDecimal<Decimal64>(value, type, name), getDecimalScale(*type)));
                break;
            case TypeIndex::Decimal128:
                arr.emplace_back(DecimalField<Decimal128>(elementAsDecimal<Decimal128>(value, type, name), getDecimalScale(*type)));
                break;
            case TypeIndex::Decimal256:
                arr.emplace_back(DecimalField<Decimal256>(elementAsDecimal<Decimal256>(value, type, name), getDecimalScale(*type)));
                break;
            case TypeIndex::Decimal512:
                arr.emplace_back(DecimalField<Decimal512>(elementAsDecimal<Decimal512>(value, type, name), getDecimalScale(*type)));
                break;
            case TypeIndex::Date:
            case TypeIndex::Date32:
                arr.emplace_back(DateLUT::instance().toDayNum(elementAsDateTime(value, name) / 1000).toUnderType());
                break;
            case TypeIndex::DateTime:
                arr.emplace_back(static_cast<UInt32>(elementAsDateTime(value, name) / 1000));
                break;
            case TypeIndex::DateTime64:
            {
                const UInt32 scale = assert_cast<const DataTypeDateTime64 &>(*type).getScale();
                arr.emplace_back(DecimalField<DateTime64>(elementAsDateTime64(value, scale, name), scale));
                break;
            }
            case TypeIndex::UUID:
                arr.emplace_back(elementAsUUID(value, name));
                break;
            case TypeIndex::UUID2:
                /// The bytes are the same 16 canonical big-endian bytes as for `UUID`; `UUID2` stores the two
                /// 64-bit halves swapped relative to `UUID`, so convert to the `UUID2` layout before inserting.
                arr.emplace_back(UUIDHelpers::swapHalves(elementAsUUID(value, name)));
                break;
            case TypeIndex::String:
                arr.emplace_back(elementAsString(value, json_format_settings));
                break;
            default:
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Array {} has unsupported nested type {}.", name, type->getName());
        }
    }
    return arr;
}

}

void MongoDBSource::insertDefaultValue(IColumn & column, const IColumn & sample_column) { column.insertFrom(sample_column, 0); }

void MongoDBSource::insertValue(IColumn & column, size_t idx, const DataTypePtr & type, const String & name, const BSON::Element & value)
{
    switch (type->getTypeId())
    {
        case TypeIndex::Int8:
            assert_cast<ColumnInt8 &>(column).insertValue(elementAsNumber<Int8>(value, name));
            break;
        case TypeIndex::UInt8:
            assert_cast<ColumnUInt8 &>(column).insertValue(elementAsNumber<UInt8>(value, name));
            break;
        case TypeIndex::Int16:
            assert_cast<ColumnInt16 &>(column).insertValue(elementAsNumber<Int16>(value, name));
            break;
        case TypeIndex::UInt16:
            assert_cast<ColumnUInt16 &>(column).insertValue(elementAsNumber<UInt16>(value, name));
            break;
        case TypeIndex::Int32:
            assert_cast<ColumnInt32 &>(column).insertValue(elementAsNumber<Int32>(value, name));
            break;
        case TypeIndex::UInt32:
            assert_cast<ColumnUInt32 &>(column).insertValue(elementAsNumber<UInt32>(value, name));
            break;
        case TypeIndex::Int64:
            assert_cast<ColumnInt64 &>(column).insertValue(elementAsNumber<Int64>(value, name));
            break;
        case TypeIndex::UInt64:
            assert_cast<ColumnUInt64 &>(column).insertValue(elementAsNumber<UInt64>(value, name));
            break;
        case TypeIndex::Int128:
            assert_cast<ColumnInt128 &>(column).insertValue(elementAsNumber<Int128>(value, name));
            break;
        case TypeIndex::UInt128:
            assert_cast<ColumnUInt128 &>(column).insertValue(elementAsNumber<UInt128>(value, name));
            break;
        case TypeIndex::Int256:
            assert_cast<ColumnInt256 &>(column).insertValue(elementAsNumber<Int256>(value, name));
            break;
        case TypeIndex::UInt256:
            assert_cast<ColumnUInt256 &>(column).insertValue(elementAsNumber<UInt256>(value, name));
            break;
        case TypeIndex::Float32:
            assert_cast<ColumnFloat32 &>(column).insertValue(elementAsNumber<Float32>(value, name));
            break;
        case TypeIndex::Float64:
            assert_cast<ColumnFloat64 &>(column).insertValue(elementAsNumber<Float64>(value, name));
            break;
        case TypeIndex::Decimal32:
            assert_cast<ColumnDecimal<Decimal32> &>(column).insertValue(elementAsDecimal<Decimal32>(value, type, name));
            break;
        case TypeIndex::Decimal64:
            assert_cast<ColumnDecimal<Decimal64> &>(column).insertValue(elementAsDecimal<Decimal64>(value, type, name));
            break;
        case TypeIndex::Decimal128:
            assert_cast<ColumnDecimal<Decimal128> &>(column).insertValue(elementAsDecimal<Decimal128>(value, type, name));
            break;
        case TypeIndex::Decimal256:
            assert_cast<ColumnDecimal<Decimal256> &>(column).insertValue(elementAsDecimal<Decimal256>(value, type, name));
            break;
        case TypeIndex::Decimal512:
            assert_cast<ColumnDecimal<Decimal512> &>(column).insertValue(elementAsDecimal<Decimal512>(value, type, name));
            break;
        case TypeIndex::Date:
            assert_cast<ColumnUInt16 &>(column).insertValue(
                static_cast<UInt16>(DateLUT::instance().toDayNum(elementAsDateTime(value, name) / 1000)));
            break;
        case TypeIndex::Date32:
            assert_cast<ColumnInt32 &>(column).insertValue(DateLUT::instance().toDayNum(elementAsDateTime(value, name) / 1000).toUnderType());
            break;
        case TypeIndex::DateTime:
            assert_cast<ColumnUInt32 &>(column).insertValue(static_cast<UInt32>(elementAsDateTime(value, name) / 1000));
            break;
        case TypeIndex::DateTime64:
        {
            auto & datetime_column = assert_cast<ColumnDecimal<DateTime64> &>(column);
            datetime_column.insertValue(elementAsDateTime64(value, datetime_column.getScale(), name));
            break;
        }
        case TypeIndex::UUID:
            assert_cast<ColumnUUID &>(column).insertValue(elementAsUUID(value, name));
            break;
        case TypeIndex::UUID2:
            /// The bytes are the same 16 canonical big-endian bytes as for `UUID`; `UUID2` stores the two
            /// 64-bit halves swapped relative to `UUID`, so convert to the `UUID2` layout before inserting.
            assert_cast<ColumnUUID &>(column).insertValue(UUIDHelpers::swapHalves(elementAsUUID(value, name)));
            break;
        case TypeIndex::String:
            assert_cast<ColumnString &>(column).insert(elementAsString(value, json_format_settings));
            break;
        case TypeIndex::Array:
        {
            if (value.type() != BSONType::ARRAY)
                throw Exception(ErrorCodes::TYPE_MISMATCH, "Type mismatch, expected array, got {} for column {}", getBSONTypeName(value.type()), name);

            const auto & [dimensions, element_info] = arrays_info[idx];
            assert_cast<ColumnArray &>(column).insert(
                elementAsArray(dimensions, value.getArray(), element_info.first, element_info.second, name, json_format_settings));
            break;
        }
        default:
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Column {} has unsupported type {}", name, type->getName());
    }
}

MongoDBSource::MongoDBSource(
    std::shared_ptr<const MongoDB::URI> uri_,
    const String & collection_name_,
    BSON::Document query_,
    MongoDB::FindOptions options_,
    SharedHeader sample_block_,
    UInt64 max_block_size_,
    const RemoteHostFilter * remote_host_filter)
    : ISource{std::make_shared<const Block>(sample_block_->cloneEmpty())}
    , database{uri_->database}
    , collection_name{collection_name_}
    , query{std::move(query_)}
    , options{std::move(options_)}
    , client{std::move(uri_), remote_host_filter}
    , sample_block{*sample_block_}
    , filled(sample_block.columns())
    , max_block_size{max_block_size_}
    , db_json_format_settings{.json= {.max_depth = 0, .quote_64bit_integers = false}}
    , json_format_settings{db_json_format_settings, 0, true, true}
{
    for (auto idx : collections::range(0, sample_block.columns()))
    {
        auto & sample_column = sample_block.getByPosition(idx);

        /// The name is owned by the block, which is not changed afterwards.
        column_positions.emplace(sample_column.name, idx);

        /// If default value for column was not provided, use default from data type.
        if (sample_column.column->empty())
            sample_column.column = sample_column.type->createColumnConstWithDefaultValue(1)->convertToFullColumnIfConst();

        if (sample_column.type->getTypeId() == TypeIndex::Array)
        {
            auto type = assert_cast<const DataTypeArray &>(*sample_column.type).getNestedType();
            size_t dimensions = 0;
            while (type->getTypeId() == TypeIndex::Array)
            {
                type = assert_cast<const DataTypeArray &>(*type).getNestedType();
                ++dimensions;
            }
            if (type->isNullable())
            {
                type = assert_cast<const DataTypeNullable &>(*type).getNestedType();
                arrays_info[idx] = {std::move(dimensions), {std::move(type), Null()}};
            }
            else
                arrays_info[idx] = {std::move(dimensions), {std::move(type), type->getDefault()}};
        }
    }
}


MongoDBSource::~MongoDBSource() = default;

Chunk MongoDBSource::generate()
{
    LOG_TEST(getLogger("MongoDBSource"), "Generate a chunk");

    if (all_read)
        return {};

    /// The connection is made here and not in the constructor, which runs while the query is planned.
    if (!cursor)
        cursor = client.find(database, collection_name, query, options);

    auto columns = sample_block.cloneEmptyColumns();
    const size_t size = columns.size();

    size_t num_rows = 0;
    while (num_rows < max_block_size)
    {
        if (isCancelled())
        {
            all_read = true;
            break;
        }

        const auto doc = cursor->next();
        if (!doc)
        {
            all_read = true;
            break;
        }

        /// One pass over the fields of the document. If a name is repeated, the first field wins.
        std::fill(filled.begin(), filled.end(), 0);
        for (const auto & value : *doc)
        {
            const auto position = column_positions.find(value.name());
            if (position == column_positions.end())
                continue;

            const size_t idx = position->second;
            if (filled[idx])
                continue;
            filled[idx] = 1;

            /// A null gets the default value below, like a missing field.
            if (value.type() == BSONType::NULL_VALUE)
                continue;

            const auto & sample_column = sample_block.getByPosition(idx);
            if (sample_column.type->isNullable())
            {
                auto & column_nullable = assert_cast<ColumnNullable &>(*columns[idx]);
                const auto & type_nullable = assert_cast<const DataTypeNullable &>(*sample_column.type);

                insertValue(column_nullable.getNestedColumn(), idx, type_nullable.getNestedType(), sample_column.name, value);
                column_nullable.getNullMapData().emplace_back(false);
            }
            else
                insertValue(*columns[idx], idx, sample_column.type, sample_column.name, value);

            filled[idx] = 2;
        }

        for (auto idx : collections::range(0, size))
            if (filled[idx] != 2)
                insertDefaultValue(*columns[idx], *sample_block.getByPosition(idx).column);

        ++num_rows;
    }

    if (num_rows == 0)
        return {};

    return Chunk(std::move(columns), num_rows);
}

}
#endif
