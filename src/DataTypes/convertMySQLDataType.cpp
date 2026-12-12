#include <DataTypes/convertMySQLDataType.h>

#include <Core/Field.h>
#include <base/types.h>
#include <Core/MultiEnum.h>
#include <Core/SettingsEnums.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/IAST.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeCustomGeo.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/IDataType.h>
#include <Common/logger_useful.h>

namespace DB
{

DataTypePtr convertMySQLDataType(MultiEnum<MySQLDataTypesSupport> type_support,
        const std::string & mysql_data_type,
        bool is_nullable,
        bool is_unsigned,
        size_t length,
        size_t precision,
        size_t scale)
{
    // Mysql returns mysql_data_type as below:
    // 1. basic_type
    // 2. basic_type options
    // 3. type_with_params(param1, param2, ...)
    // 4. type_with_params(param1, param2, ...) options
    // The options can be unsigned, zerofill, or some other strings.
    auto data_type = std::string_view(mysql_data_type);
    const auto type_end_pos = data_type.find_first_of(R"(( )"); // FIXME: fix style-check script instead
    const auto type_name = data_type.substr(0, type_end_pos);

    DataTypePtr res;

    if (type_name == "tinyint")
    {
        if (is_unsigned)
            res = make_intrusive<DataTypeUInt8>();
        else
            res = make_intrusive<DataTypeInt8>();
    }
    else if (type_name == "smallint")
    {
        if (is_unsigned)
            res = make_intrusive<DataTypeUInt16>();
        else
            res = make_intrusive<DataTypeInt16>();
    }
    else if (type_name == "int" || type_name == "mediumint" || type_name == "integer")
    {
        if (is_unsigned)
            res = make_intrusive<DataTypeUInt32>();
        else
            res = make_intrusive<DataTypeInt32>();
    }
    else if (type_name == "bigint")
    {
        if (is_unsigned)
            res = make_intrusive<DataTypeUInt64>();
        else
            res = make_intrusive<DataTypeInt64>();
    }
    else if (type_name == "float")
        res = make_intrusive<DataTypeFloat32>();
    else if (type_name == "double")
        res = make_intrusive<DataTypeFloat64>();
    else if (type_name == "date")
     {
        if (type_support.isSet(MySQLDataTypesSupport::DATE2DATE32))
            res = make_intrusive<DataTypeDate32>();
        else if (type_support.isSet(MySQLDataTypesSupport::DATE2STRING))
            res = make_intrusive<DataTypeString>();
        else
            res = make_intrusive<DataTypeDate>();
    }
    else if (type_name == "binary")
    {
        //compatible with binary(0) DataType
        if (length == 0) length = 1;
        res = make_intrusive<DataTypeFixedString>(length);
    }
    else if (type_name == "datetime" || type_name == "timestamp")
    {
        if (!type_support.isSet(MySQLDataTypesSupport::DATETIME64))
        {
            res = make_intrusive<DataTypeDateTime>();
        }
        else if (type_name == "timestamp" && scale == 0)
        {
            res = make_intrusive<DataTypeDateTime>();
        }
        else if (type_name == "datetime" || type_name == "timestamp")
        {
            res = make_intrusive<DataTypeDateTime64>(static_cast<UInt32>(scale));
        }
    }
    else if (type_name == "bit")
    {
        res = make_intrusive<DataTypeUInt64>();
    }
    else if (type_support.isSet(MySQLDataTypesSupport::DECIMAL) && (type_name == "numeric" || type_name == "decimal"))
    {
        if (precision <=  DataTypeDecimalBase<Decimal32>::maxPrecision())
            res = make_intrusive<DataTypeDecimal<Decimal32>>(static_cast<UInt32>(precision), static_cast<UInt32>(scale));
        else if (precision <= DataTypeDecimalBase<Decimal64>::maxPrecision())
            res = make_intrusive<DataTypeDecimal<Decimal64>>(static_cast<UInt32>(precision), static_cast<UInt32>(scale));
        else if (precision <= DataTypeDecimalBase<Decimal128>::maxPrecision())
            res = make_intrusive<DataTypeDecimal<Decimal128>>(static_cast<UInt32>(precision), static_cast<UInt32>(scale));
        else if (precision <= DataTypeDecimalBase<Decimal256>::maxPrecision())
            res = make_intrusive<DataTypeDecimal<Decimal256>>(static_cast<UInt32>(precision), static_cast<UInt32>(scale));
        else if (precision <= DataTypeDecimalBase<Decimal512>::maxPrecision())
            res = make_intrusive<DataTypeDecimal<Decimal512>>(static_cast<UInt32>(precision), static_cast<UInt32>(scale));
    }
    else if (type_name == "point")
    {
        /// `Point` is supported unconditionally for backward compatibility (since version 24.1).
        res = DataTypeFactory::instance().get("Point");
    }
    else if (type_support.isSet(MySQLDataTypesSupport::GEOMETRY) && type_name == "linestring")
    {
        res = DataTypeFactory::instance().get("LineString");
    }
    else if (type_support.isSet(MySQLDataTypesSupport::GEOMETRY) && type_name == "polygon")
    {
        res = DataTypeFactory::instance().get("Polygon");
    }
    else if (type_support.isSet(MySQLDataTypesSupport::GEOMETRY) && type_name == "multilinestring")
    {
        res = DataTypeFactory::instance().get("MultiLineString");
    }
    else if (type_support.isSet(MySQLDataTypesSupport::GEOMETRY) && type_name == "multipolygon")
    {
        res = DataTypeFactory::instance().get("MultiPolygon");
    }
    else if (type_support.isSet(MySQLDataTypesSupport::GEOMETRY) && type_name == "multipoint")
    {
        res = DataTypeFactory::instance().get("MultiPoint");
    }
    else if (type_support.isSet(MySQLDataTypesSupport::GEOMETRY) && type_name == "geometry")
    {
        /// The generic `GEOMETRY` column can hold a value of any subtype, so it is mapped to the
        /// umbrella `Geometry` type (a `Variant` over the concrete geometric types). Reading a value
        /// whose subtype has no ClickHouse counterpart (`GEOMETRYCOLLECTION`) throws at
        /// read time; this incompatibility is accepted in exchange for a proper geometric type.
        res = DataTypeFactory::instance().get("Geometry");
    }

    /// String is the fallback for all unknown types. In particular, the spatial type
    /// `GEOMETRYCOLLECTION` has no ClickHouse counterpart and falls back to String.
    if (!res)
        res = make_intrusive<DataTypeString>();

    if (is_nullable)
    {
        /// A mapped type that cannot be inside `Nullable` (the `Array`/`Variant`-based geometric
        /// types) falls back to `Nullable(String)` holding MySQL's own bytes (SRID prefix + WKB),
        /// matching the result-set path.
        if (res->canBeInsideNullable())
            res = make_intrusive<DataTypeNullable>(res);
        else
            res = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>());
    }

    return res;
}

#if USE_MYSQL
DataTypePtr convertMySQLDataType(MultiEnum<MySQLDataTypesSupport> type_support, const mysqlxx::Field & field, bool use_nulls)
{
    const bool is_nullable = use_nulls && !(field.flags & mysqlxx::FieldFlag::NOT_NULL);
    const bool is_unsigned = (field.flags & mysqlxx::FieldFlag::UNSIGNED);

    DataTypePtr res;

    switch (field.type)
    {
        case mysqlxx::FieldType::Tiny:
            if (is_unsigned)
                res = make_intrusive<DataTypeUInt8>();
            else
                res = make_intrusive<DataTypeInt8>();
            break;
        case mysqlxx::FieldType::Short:
            if (is_unsigned)
                res = make_intrusive<DataTypeUInt16>();
            else
                res = make_intrusive<DataTypeInt16>();
            break;
        case mysqlxx::FieldType::Int24: /// Treat int24 as int32.
        case mysqlxx::FieldType::Long:
            if (is_unsigned)
                res = make_intrusive<DataTypeUInt32>();
            else
                res = make_intrusive<DataTypeInt32>();
            break;
        case mysqlxx::FieldType::LongLong:
            if (is_unsigned)
                res = make_intrusive<DataTypeUInt64>();
            else
                res = make_intrusive<DataTypeInt64>();
            break;

        case mysqlxx::FieldType::Decimal:
        case mysqlxx::FieldType::NewDecimal:
            if (type_support.isSet(MySQLDataTypesSupport::DECIMAL))
            {
                /// MySQL includes the room for the sign and the decimal point in the declared length.
                UInt32 precision = static_cast<UInt32>(field.length);
                if (field.decimals > 0 && precision > 0)
                    precision -= 1; /// Decimal point.
                if (!is_unsigned && precision > 0)
                    precision -= 1; /// Sign.
                if (precision > 0 && precision <= DataTypeDecimalBase<Decimal256>::maxPrecision())
                    res = createDecimal<DataTypeDecimal>(precision, field.decimals);
            }
            break;

        case mysqlxx::FieldType::Float:
            res = make_intrusive<DataTypeFloat32>();
            break;
        case mysqlxx::FieldType::Double:
            res = make_intrusive<DataTypeFloat64>();
            break;

        case mysqlxx::FieldType::Bit:
            res = make_intrusive<DataTypeUInt64>();
            break;

        case mysqlxx::FieldType::DateTime:
        case mysqlxx::FieldType::Timestamp:
            if (!type_support.isSet(MySQLDataTypesSupport::DATETIME64))
                res = make_intrusive<DataTypeDateTime>();
            else if (field.type == mysqlxx::FieldType::Timestamp && field.decimals == 0)
                res = make_intrusive<DataTypeDateTime>();
            else
                res = make_intrusive<DataTypeDateTime64>(field.decimals);
            break;

        case mysqlxx::FieldType::Date:
        case mysqlxx::FieldType::NewDate:
            if (type_support.isSet(MySQLDataTypesSupport::DATE2DATE32))
                res = make_intrusive<DataTypeDate32>();
            else if (type_support.isSet(MySQLDataTypesSupport::DATE2STRING))
                res = make_intrusive<DataTypeString>();
            else
                res = make_intrusive<DataTypeDate>();
            break;

        case mysqlxx::FieldType::Geometry:
            /// A query result set reports the `Geometry` type for a value of any spatial subtype
            /// (`POINT`, `LINESTRING`, `POLYGON`, ...) without exposing which one it is, so the concrete
            /// ClickHouse geometric type cannot be inferred here. Guessing `Point` makes reading any
            /// non-`Point` value throw at read time (`Only Point data type is supported`), so the value is
            /// left as the raw WKB `String` fallback instead. The concrete-type mapping controlled by
            /// `mysql_datatypes_support_level` is applied only where MySQL exposes the concrete column type
            /// (the table-name path, via the string overload above).
            break;

        case mysqlxx::FieldType::Null:
            res = make_intrusive<DataTypeNothing>();
            break;

        default:
            /// String is the fallback for TIME, YEAR, all string/blob types, and any unknown type.
            break;
    }

    if (!res)
        res = make_intrusive<DataTypeString>();

    if (is_nullable && !res->isNullable())
        res = make_intrusive<DataTypeNullable>(res);

    return res;
}
#endif

}
