#include <Storages/BigQuery/BigQueryArrowConversions.h>

#if USE_BIGQUERY_STORAGE_API

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsDateTime.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Processors/Formats/Impl/ArrowIPC/ArrowIPCMessages.h>
#include <Processors/Formats/Impl/ArrowIPC/SchemaConverter.h>
#include <Storages/BigQuery/BigQueryConversions.h>
#include <base/arithmeticOverflow.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

using ArrowIPC::ArrowField;
using ArrowIPC::ArrowType;
using ArrowIPC::TypeKind;

bool isReadableAsArrow(BigQueryField::Type type)
{
    return type != BigQueryField::Type::Interval && type != BigQueryField::Type::Range;
}

/// The rows of `column` that have no value of their own: NULLs, and the rows inside a NULL record.
/// The values of a column that is not converted are left as the Arrow reader made them.
ColumnPtr convertField(const ColumnPtr & column, const BigQueryField & field, const DataTypePtr & declared_type, std::optional<NullMapView> ancestor_nulls);

/// Converts the values of a field that are not in an array: `column` is `Nullable` exactly if the field is NULLABLE.
ColumnPtr convertValues(const ColumnPtr & column, const BigQueryField & field, const DataTypePtr & declared_type, std::optional<NullMapView> ancestor_nulls)
{
    ColumnPtr values = column;
    const ColumnNullable * nullable = typeid_cast<const ColumnNullable *>(column.get());
    std::optional<NullMapView> own_nulls;
    if (nullable)
    {
        values = nullable->getNestedColumnPtr();
        /// A column without a null map has no NULLs.
        own_nulls = nullable->tryGetNullMapData();
    }

    const size_t rows = values->size();

    NullMap combined_nulls;
    std::optional<NullMapView> nulls = own_nulls ? own_nulls : ancestor_nulls;
    if (own_nulls && ancestor_nulls)
    {
        combined_nulls.resize(rows);
        for (size_t i = 0; i < rows; ++i)
            combined_nulls[i] = (*own_nulls)[i] | (*ancestor_nulls)[i];
        nulls = combined_nulls;
    }

    switch (field.type)
    {
        case BigQueryField::Type::Geography:
        {
            /// `Geometry` is a `Variant`, which represents a NULL by itself.
            const auto & texts = assert_cast<const ColumnString &>(*values);
            auto result = declared_type->createColumn();
            result->reserve(rows);
            for (size_t i = 0; i < rows; ++i)
            {
                if (nulls && (*nulls)[i])
                    result->insertDefault();
                else
                    insertBigQueryGeographyValue(*result, declared_type, field, String(texts.getDataAt(i)));
            }
            return result;
        }
        case BigQueryField::Type::DateTime:
        {
            /// The value is the civil time read as if it were in UTC; it becomes the point in time the column's zone shows it.
            const auto & type = assert_cast<const DataTypeDateTime64 &>(removeNullable(*declared_type));
            const auto & time_zone = type.hasExplicitTimeZone() ? type.getTimeZone() : DateLUT::instance();
            const Int64 multiplier = DecimalUtils::scaleMultiplier<Int64>(type.getScale());
            const auto & civil = assert_cast<const ColumnDateTime64 &>(*values).getData();
            auto result = ColumnDateTime64::create(rows, type.getScale());
            auto & data = result->getData();
            for (size_t i = 0; i < rows; ++i)
            {
                if (nulls && (*nulls)[i])
                {
                    data[i] = 0;
                    continue;
                }
                const Int64 value = civil[i].value;
                const Int64 seconds = value / multiplier - (value % multiplier < 0 ? 1 : 0);
                Int64 point = 0;
                if (common::subOverflow(value, time_zone.timezoneOffsetAtLocalTime(seconds) * multiplier, point))
                    throw Exception(
                        ErrorCodes::INCORRECT_DATA, "The value of the BigQuery DATETIME field '{}' is out of range", field.name);
                data[i] = DateTime64(point);
            }
            if (!nullable)
                return result;
            return ColumnNullable::create(std::move(result), nullable->tryGetNullMapColumnPtr());
        }
        case BigQueryField::Type::Record:
        {
            const auto & tuple = assert_cast<const ColumnTuple &>(*values);
            const auto & declared_tuple = assert_cast<const DataTypeTuple &>(removeNullable(*declared_type));

            Columns elements(field.children.size());
            for (size_t i = 0; i < field.children.size(); ++i)
                elements[i] = convertField(tuple.getColumnPtr(i), field.children[i], declared_tuple.getElement(i), nulls);
            ColumnPtr result = ColumnTuple::create(std::move(elements));

            if (!nullable)
                return result;
            if (declared_type->isNullable())
                return ColumnNullable::create(result, nullable->tryGetNullMapColumnPtr());

            /// The record is NULLABLE, and the column is declared without `Nullable`: a NULL is a record of defaults.
            if (!own_nulls || memoryIsZero(own_nulls->data(), 0, own_nulls->size()))
                return result;
            auto with_defaults = result->cloneEmpty();
            with_defaults->reserve(rows);
            for (size_t i = 0; i < rows; ++i)
            {
                if ((*own_nulls)[i])
                    with_defaults->insertDefault();
                else
                    with_defaults->insertFrom(*result, i);
            }
            return with_defaults;
        }
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The BigQuery field '{}' does not need a conversion from Arrow", field.name);
    }
}

ColumnPtr convertField(const ColumnPtr & column, const BigQueryField & field, const DataTypePtr & declared_type, std::optional<NullMapView> ancestor_nulls)
{
    if (!bigQueryFieldNeedsArrowConversion(field, declared_type))
        return column;

    if (field.repeated)
    {
        /// The elements of an array are rows of their own, and an array cannot have a NULL element.
        const auto & array = assert_cast<const ColumnArray &>(*column);
        const auto & element_type = assert_cast<const DataTypeArray &>(*declared_type).getNestedType();
        return ColumnArray::create(convertValues(array.getDataPtr(), field, element_type, std::nullopt), array.getOffsetsPtr());
    }

    return convertValues(column, field, declared_type, ancestor_nulls);
}

const char * arrowTypeName(TypeKind kind)
{
    switch (kind)
    {
        case TypeKind::Null: return "null";
        case TypeKind::Int: return "int";
        case TypeKind::FloatingPoint: return "floating point";
        case TypeKind::Bool: return "bool";
        case TypeKind::Decimal: return "decimal";
        case TypeKind::Date: return "date";
        case TypeKind::Time: return "time";
        case TypeKind::Timestamp: return "timestamp";
        case TypeKind::Duration: return "duration";
        case TypeKind::Interval: return "interval";
        case TypeKind::Utf8: return "utf8";
        case TypeKind::LargeUtf8: return "large_utf8";
        case TypeKind::Binary: return "binary";
        case TypeKind::LargeBinary: return "large_binary";
        case TypeKind::BinaryView: return "binary_view";
        case TypeKind::Utf8View: return "utf8_view";
        case TypeKind::FixedSizeBinary: return "fixed_size_binary";
        case TypeKind::List: return "list";
        case TypeKind::LargeList: return "large_list";
        case TypeKind::FixedSizeList: return "fixed_size_list";
        case TypeKind::ListView: return "list_view";
        case TypeKind::LargeListView: return "large_list_view";
        case TypeKind::Struct: return "struct";
        case TypeKind::Map: return "map";
        case TypeKind::Union: return "union";
        case TypeKind::RunEndEncoded: return "run_end_encoded";
        case TypeKind::Unsupported: return "unsupported";
    }
}

const char * bigQueryTypeName(BigQueryField::Type type)
{
    switch (type)
    {
        case BigQueryField::Type::String: return "STRING";
        case BigQueryField::Type::Bytes: return "BYTES";
        case BigQueryField::Type::Integer: return "INT64";
        case BigQueryField::Type::Float: return "FLOAT64";
        case BigQueryField::Type::Boolean: return "BOOL";
        case BigQueryField::Type::Timestamp: return "TIMESTAMP";
        case BigQueryField::Type::Date: return "DATE";
        case BigQueryField::Type::Time: return "TIME";
        case BigQueryField::Type::DateTime: return "DATETIME";
        case BigQueryField::Type::Numeric: return "NUMERIC";
        case BigQueryField::Type::BigNumeric: return "BIGNUMERIC";
        case BigQueryField::Type::Geography: return "GEOGRAPHY";
        case BigQueryField::Type::JSON: return "JSON";
        case BigQueryField::Type::Interval: return "INTERVAL";
        case BigQueryField::Type::Range: return "RANGE";
        case BigQueryField::Type::Record: return "STRUCT";
    }
}

/// The type of a value of the field in ClickHouse: without the array of a REPEATED field and without `Nullable`.
DataTypePtr valueTypeOfField(const BigQueryField & field)
{
    DataTypePtr type = field.data_type;
    if (!type)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The BigQuery field '{}' has no ClickHouse type", field.name);
    if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
        type = array->getNestedType();
    return removeNullable(type);
}

DataTypePtr declaredValueTypeOfField(const BigQueryField & field, const DataTypePtr & declared_type)
{
    if (field.repeated)
        return removeNullable(assert_cast<const DataTypeArray &>(*declared_type).getNestedType());
    return removeNullable(declared_type);
}

/// https://cloud.google.com/bigquery/docs/reference/storage#arrow_schema_details
/// The parameters that change what the Arrow reader makes of a value are compared as well: a decimal of
/// another scale would be rounded to the scale of the declared type, and a civil time would be taken for a
/// point in time. The unit of a time is not one of them: the reader converts it.
/// A `STRING`, a `JSON` and a `GEOGRAPHY` are the same type in Arrow, so one replaced with another is not
/// noticed here: the column gets the text, which is not a valid value only for a `GEOGRAPHY`, and there
/// the conversion of the text fails.
bool arrowTypeMatches(const ArrowType & type, const BigQueryField & field)
{
    switch (field.type)
    {
        case BigQueryField::Type::String:
        case BigQueryField::Type::Geography:
        case BigQueryField::Type::JSON:
            return type.kind == TypeKind::Utf8 || type.kind == TypeKind::LargeUtf8;
        case BigQueryField::Type::Bytes:
            return type.kind == TypeKind::Binary || type.kind == TypeKind::LargeBinary;
        case BigQueryField::Type::Integer:
            return type.kind == TypeKind::Int && type.is_signed && type.bit_width == 64;
        case BigQueryField::Type::Float:
            return type.kind == TypeKind::FloatingPoint;
        case BigQueryField::Type::Boolean:
            return type.kind == TypeKind::Bool;
        case BigQueryField::Type::Timestamp:
            /// A point in time has a time zone (UTC), and a civil time has none.
            return type.kind == TypeKind::Timestamp && !type.timezone.empty();
        case BigQueryField::Type::DateTime:
            return type.kind == TypeKind::Timestamp && type.timezone.empty();
        case BigQueryField::Type::Date:
            return type.kind == TypeKind::Date;
        case BigQueryField::Type::Time:
            return type.kind == TypeKind::Time;
        case BigQueryField::Type::Numeric:
        case BigQueryField::Type::BigNumeric:
        {
            if (type.kind != TypeKind::Decimal)
                return false;
            const auto value_type = valueTypeOfField(field);
            return isDecimal(value_type) && type.precision >= 0 && type.scale >= 0
                && static_cast<UInt32>(type.precision) == getDecimalPrecision(*value_type)
                && static_cast<UInt32>(type.scale) == getDecimalScale(*value_type);
        }
        case BigQueryField::Type::Record:
            return type.kind == TypeKind::Struct;
        case BigQueryField::Type::Interval:
        case BigQueryField::Type::Range:
            return false;
    }
}

[[noreturn]] void throwSchemaChanged(const String & table_name, const String & path, const String & reason)
{
    throw Exception(
        ErrorCodes::INCORRECT_DATA,
        "The schema of the BigQuery table {} changed between query analysis and execution: column '{}' {}. "
        "Re-run the query",
        table_name, path, reason);
}

void checkArrowField(const ArrowField & arrow_field, const BigQueryField & field, const String & table_name, const String & path)
{
    const ArrowType * type = &arrow_field.type;

    const bool is_list = type->kind == TypeKind::List || type->kind == TypeKind::LargeList;
    if (field.repeated != is_list)
        throwSchemaChanged(
            table_name, path,
            field.repeated ? fmt::format("was an ARRAY, and is now read as the Arrow type '{}'", arrowTypeName(type->kind))
                           : "was not an ARRAY, and is now read as an Arrow list");
    if (is_list)
    {
        if (type->children.size() != 1)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The Arrow list of the BigQuery column '{}' has no element type", path);
        type = &type->children.front().type;
    }

    if (!arrowTypeMatches(*type, field))
    {
        /// With the parameters that are compared.
        String expected = bigQueryTypeName(field.type);
        if (field.type == BigQueryField::Type::Numeric || field.type == BigQueryField::Type::BigNumeric)
        {
            const auto value_type = valueTypeOfField(field);
            expected += fmt::format("({}, {})", getDecimalPrecision(*value_type), getDecimalScale(*value_type));
        }
        String actual = arrowTypeName(type->kind);
        if (type->kind == TypeKind::Decimal)
            actual += fmt::format("({}, {})", type->precision, type->scale);
        else if (type->kind == TypeKind::Timestamp)
            actual += type->timezone.empty() ? " without a time zone" : " with a time zone";
        throwSchemaChanged(table_name, path, fmt::format("was {}, and is now read as the Arrow type '{}'", expected, actual));
    }

    if (field.type != BigQueryField::Type::Record)
        return;

    /// The fields of a struct are matched by name, so only the set of them is compared.
    if (type->children.size() != field.children.size())
        throwSchemaChanged(
            table_name, path, fmt::format("had {} fields, and now has {}", field.children.size(), type->children.size()));
    for (const auto & child : field.children)
    {
        const String child_path = path + "." + child.name;
        const auto it = std::ranges::find_if(type->children, [&](const ArrowField & candidate) { return candidate.name == child.name; });
        if (it == type->children.end())
            throwSchemaChanged(table_name, child_path, "is not there anymore");
        checkArrowField(*it, child, table_name, child_path);
    }
}

}

void checkBigQueryFieldIsReadableAsArrow(const BigQueryField & field)
{
    /// The Arrow form of these types and the text form `tabledata.list` returns them in (which is what a column
    /// of the type `String` they are mapped to holds) are different representations, and the conversion between
    /// them is not implemented.
    if (!isReadableAsArrow(field.type))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Reading a BigQuery {} column ('{}') through the Storage Read API is not supported. "
            "Do not read the column, or disable the setting `bigquery_use_storage_read_api` for the query",
            bigQueryTypeName(field.type), field.name);
    for (const auto & child : field.children)
        checkBigQueryFieldIsReadableAsArrow(child);
}

bool bigQueryFieldIsReadableAsArrow(const BigQueryField & field)
{
    return isReadableAsArrow(field.type) && std::ranges::all_of(field.children, bigQueryFieldIsReadableAsArrow);
}

bool bigQueryFieldNeedsArrowConversion(const BigQueryField & field, const DataTypePtr & declared_type)
{
    switch (field.type)
    {
        case BigQueryField::Type::Geography:
            return true;
        case BigQueryField::Type::DateTime:
        {
            /// A type without a time zone takes the time zone of the query, which may be another one than UTC.
            const auto value_type = declaredValueTypeOfField(field, declared_type);
            const auto & type = assert_cast<const DataTypeDateTime64 &>(*value_type);
            return !type.hasExplicitTimeZone() || type.getTimeZone().getTimeZone() != "UTC";
        }
        case BigQueryField::Type::Record:
        {
            const auto value_type = declaredValueTypeOfField(field, declared_type);
            const auto & declared_tuple = assert_cast<const DataTypeTuple &>(*value_type);
            for (size_t i = 0; i < field.children.size(); ++i)
                if (bigQueryFieldNeedsArrowConversion(field.children[i], declared_tuple.getElement(i)))
                    return true;
            return false;
        }
        default:
            return false;
    }
}

DataTypePtr bigQueryArrowReadType(const BigQueryField & field, const DataTypePtr & declared_type)
{
    if (!bigQueryFieldNeedsArrowConversion(field, declared_type))
        return declared_type;

    DataTypePtr base;
    if (field.type == BigQueryField::Type::Geography)
    {
        base = make_intrusive<DataTypeString>();
    }
    else if (field.type == BigQueryField::Type::DateTime)
    {
        base = valueTypeOfField(field);
    }
    else
    {
        const auto value_type = declaredValueTypeOfField(field, declared_type);
        const auto & declared_tuple = assert_cast<const DataTypeTuple &>(*value_type);

        DataTypes elements;
        Names names;
        elements.reserve(field.children.size());
        names.reserve(field.children.size());
        for (size_t i = 0; i < field.children.size(); ++i)
        {
            elements.push_back(bigQueryArrowReadType(field.children[i], declared_tuple.getElement(i)));
            names.push_back(field.children[i].name);
        }
        base = make_intrusive<DataTypeTuple>(elements, names);
    }

    if (field.repeated)
        return make_intrusive<DataTypeArray>(base);
    /// The NULLs are kept, whatever the column is declared as, to tell a row without a value from an empty one.
    if (!field.required)
        return makeNullable(base);
    return base;
}

ColumnPtr convertBigQueryArrowColumn(const ColumnPtr & column, const BigQueryField & field, const DataTypePtr & declared_type)
{
    return convertField(column->convertToFullColumnIfConst(), field, declared_type, std::nullopt);
}

void checkBigQueryArrowSchema(std::string_view serialized_schema, const BigQueryFields & fields, const String & table_name)
{
    const auto schema = ArrowIPC::parseSchemaMessage(serialized_schema);

    for (const auto & field : fields)
    {
        const auto it = std::ranges::find_if(schema.fields, [&](const ArrowField & candidate) { return candidate.name == field.name; });
        if (it == schema.fields.end())
            throwSchemaChanged(table_name, field.name, "is not in the schema of the read session");
        checkArrowField(*it, field, table_name, field.name);
    }
}

}

#endif
