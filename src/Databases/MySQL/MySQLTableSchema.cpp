#include <Databases/MySQL/MySQLTableSchema.h>

#include <Databases/MySQL/MySQLDDLParser.h>

#include <Common/Exception.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Stringifier.h>

#include <sstream>


namespace DB
{

namespace ErrorCodes
{
    extern const int MYSQL_REPLICATION_ERROR;
}

namespace MySQLReplication
{

String ColumnDataType::toString() const
{
    auto with_sign = [&](String name)
    {
        if (is_unsigned)
            name += " unsigned";
        return name;
    };

    auto with_scale = [&](const char * name)
    {
        return scale ? fmt::format("{}({})", name, scale) : String(name);
    };

    auto with_values = [&](const char * name)
    {
        String res = name;
        res += '(';
        for (size_t i = 0; i < values.size(); ++i)
        {
            if (i)
                res += ',';
            res += '\'';
            for (char c : values[i])
            {
                if (c == '\'' || c == '\\')
                    res += c;
                res += c;
            }
            res += '\'';
        }
        res += ')';
        return res;
    };

    switch (kind)
    {
        case Kind::TinyInt: return with_sign("tinyint");
        case Kind::SmallInt: return with_sign("smallint");
        case Kind::MediumInt: return with_sign("mediumint");
        case Kind::Int: return with_sign("int");
        case Kind::BigInt: return with_sign("bigint");
        case Kind::Float: return with_sign(precision ? fmt::format("float({},{})", precision, scale) : "float");
        case Kind::Double: return with_sign(precision ? fmt::format("double({},{})", precision, scale) : "double");
        case Kind::Decimal: return with_sign(fmt::format("decimal({},{})", precision, scale));
        case Kind::Date: return "date";
        case Kind::DateTime: return with_scale("datetime");
        case Kind::Timestamp: return with_scale("timestamp");
        case Kind::Time: return with_scale("time");
        case Kind::Year: return "year";
        case Kind::Char: return fmt::format("char({})", length);
        case Kind::VarChar: return fmt::format("varchar({})", length);
        case Kind::Text:
            return length == 255 ? "tinytext" : (length == 16777215 ? "mediumtext" : (length == 4294967295 ? "longtext" : "text"));
        case Kind::Binary: return fmt::format("binary({})", length);
        case Kind::VarBinary: return fmt::format("varbinary({})", length);
        case Kind::Blob:
            return length == 255 ? "tinyblob" : (length == 16777215 ? "mediumblob" : (length == 4294967295 ? "longblob" : "blob"));
        case Kind::Bit: return fmt::format("bit({})", length);
        case Kind::Enum: return with_values("enum");
        case Kind::Set: return with_values("set");
        case Kind::JSON: return "json";
        case Kind::Geometry: return "geometry";
        case Kind::Vector: return fmt::format("vector({})", length);
        case Kind::UUID: return "uuid";
        case Kind::Inet4: return "inet4";
        case Kind::Inet6: return "inet6";
    }
    UNREACHABLE();
}

std::optional<size_t> TableSchema::tryGetColumnPosition(std::string_view name) const
{
    for (size_t i = 0; i < columns.size(); ++i)
        if (equalsCaseInsensitive(columns[i].name, name))
            return i;
    return {};
}

const ColumnDefinition * TableSchema::tryGetColumn(std::string_view name) const
{
    if (auto position = tryGetColumnPosition(name))
        return &columns[*position];
    return nullptr;
}

bool TableSchema::isKeyColumn(std::string_view name) const
{
    return std::ranges::any_of(key_columns, [&](const String & key_column) { return equalsCaseInsensitive(key_column, name); });
}

String TableSchema::getReasonKeyCannotIdentifyRows(const Strings & columns_of_key) const
{
    /// The values of an `ENUM` and of a `SET` are strings in ClickHouse. With an empty string among the values of the type,
    /// or with a value which is twice among them, two different values of MySQL are the same string: the empty value and the value which is not of the list
    /// (the number zero) for an `ENUM`, the empty set and the set of the empty value for a `SET`. In a column
    /// of the key they would be one row.
    for (const auto & name : columns_of_key)
    {
        const auto * column = tryGetColumn(name);
        if (!column || (column->type.kind != ColumnDataType::Kind::Enum && column->type.kind != ColumnDataType::Kind::Set))
            continue;
        if (std::ranges::find(column->type.values, String()) != column->type.values.end())
            return fmt::format(
                "the column {} of the key of the table has the type {} with an empty string among its values: "
                "different values of such a column are the same string, so the rows cannot be told apart", column->name, column->type.toString());

        /// MySQL accepts the same value twice in the list when the mode is not strict (with a warning). The two members
        /// are different values in MySQL (different numbers of an `ENUM`, different bits of a `SET`), but the same string.
        const auto & values = column->type.values;
        for (size_t i = 0; i < values.size(); ++i)
            if (std::find(values.begin() + i + 1, values.end(), values[i]) != values.end())
                return fmt::format(
                    "the column {} of the key of the table has the type {} with the value {} twice among its values: "
                    "different values of such a column are the same string, so the rows cannot be told apart",
                    column->name, column->type.toString(), values[i]);

        /// A value of a `SET` is the list of its members joined with commas. With a comma in a member, two different
        /// sets can be the same string: the set of the member `a,b` and the set of the members `a` and `b`. MySQL itself
        /// does not accept such a member, but the check is cheap and does not depend on it.
        if (column->type.kind == ColumnDataType::Kind::Set)
            for (const auto & value : values)
                if (value.contains(','))
                    return fmt::format(
                        "the column {} of the key of the table has the type {} with the value {} which has a comma: "
                        "different values of such a column are the same string, so the rows cannot be told apart",
                        column->name, column->type.toString(), value);
    }

    return {};
}

void TableSchema::chooseKey(const VectorWithMemoryTracking<KeyCandidate> & candidates)
{
    const KeyCandidate * chosen = nullptr;
    for (const auto & candidate : candidates)
    {
        if (candidate.columns.empty())
            continue;

        if (!chosen)
            chosen = &candidate;

        if (getReasonKeyCannotIdentifyRows(candidate.columns).empty())
        {
            chosen = &candidate;
            break;
        }
    }

    key_columns = chosen ? chosen->columns : Strings{};
    key_name = chosen ? chosen->name : String{};
}

String TableSchema::toJSON() const
{
    Poco::JSON::Object object;

    Poco::JSON::Array columns_array;
    for (const auto & column : columns)
    {
        Poco::JSON::Object column_object;
        column_object.set("name", column.name);
        column_object.set("type", column.type.toString());
        column_object.set("nullable", column.nullable);
        if (!column.charset.empty())
            column_object.set("charset", column.charset);
        columns_array.add(column_object);
    }
    object.set("columns", columns_array);

    Poco::JSON::Array key_array;
    for (const auto & name : key_columns)
        key_array.add(name);
    object.set("key_columns", key_array);
    object.set("key_name", key_name);
    object.set("default_charset", default_charset);

    std::ostringstream out; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    out.exceptions(std::ios::failbit);
    Poco::JSON::Stringifier::stringify(object, out);
    return out.str();
}

TableSchema TableSchema::fromJSON(const String & json)
{
    TableSchema res;

    try
    {
        Poco::JSON::Parser parser;
        auto object = parser.parse(json).extract<Poco::JSON::Object::Ptr>();

        auto columns_array = object->getArray("columns");
        if (!columns_array)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "no columns");

        for (size_t i = 0; i < columns_array->size(); ++i)
        {
            auto column_object = columns_array->getObject(static_cast<unsigned>(i));
            ColumnDefinition column;
            column.name = column_object->getValue<String>("name");
            column.type = parseColumnDataType(column_object->getValue<String>("type"));
            column.nullable = column_object->getValue<bool>("nullable");
            if (column_object->has("charset"))
                column.charset = column_object->getValue<String>("charset");
            res.columns.push_back(std::move(column));
        }

        if (auto key_array = object->getArray("key_columns"))
            for (size_t i = 0; i < key_array->size(); ++i)
                res.key_columns.push_back(key_array->getElement<String>(static_cast<unsigned>(i)));

        res.key_name = object->optValue<String>("key_name", "");
        res.default_charset = object->optValue<String>("default_charset", "");
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "Cannot read the structure of a MySQL table from its saved form: {}", e.displayText());
    }

    return res;
}

DataTypePtr getClickHouseType(const ColumnDataType & type, bool nullable)
{
    using Kind = ColumnDataType::Kind;

    DataTypePtr res;
    switch (type.kind)
    {
        case Kind::TinyInt:
            res = type.is_unsigned ? DataTypePtr(make_intrusive<DataTypeUInt8>()) : DataTypePtr(make_intrusive<DataTypeInt8>());
            break;
        case Kind::SmallInt:
            res = type.is_unsigned ? DataTypePtr(make_intrusive<DataTypeUInt16>()) : DataTypePtr(make_intrusive<DataTypeInt16>());
            break;
        case Kind::MediumInt:
        case Kind::Int:
            res = type.is_unsigned ? DataTypePtr(make_intrusive<DataTypeUInt32>()) : DataTypePtr(make_intrusive<DataTypeInt32>());
            break;
        case Kind::BigInt:
            res = type.is_unsigned ? DataTypePtr(make_intrusive<DataTypeUInt64>()) : DataTypePtr(make_intrusive<DataTypeInt64>());
            break;
        case Kind::Float:
            res = make_intrusive<DataTypeFloat32>();
            break;
        case Kind::Double:
            res = make_intrusive<DataTypeFloat64>();
            break;
        case Kind::Decimal:
            res = createDecimal<DataTypeDecimal>(type.precision, type.scale);
            break;
        case Kind::Date:
            res = make_intrusive<DataTypeDate32>();
            break;
        case Kind::DateTime:
            /// A value of `DATETIME` is a date and a time of day without a time zone. It is kept as it is written:
            /// with the UTC time zone the text of the value in ClickHouse is the same as in MySQL
            /// whatever the time zone of the server and of the session is.
            res = make_intrusive<DataTypeDateTime64>(type.scale, "UTC");
            break;
        case Kind::Timestamp:
            /// A value of `TIMESTAMP` is a point in time.
            if (type.scale == 0)
                res = make_intrusive<DataTypeDateTime>();
            else
                res = make_intrusive<DataTypeDateTime64>(type.scale);
            break;
        case Kind::Time:
            if (type.scale == 0)
                res = make_intrusive<DataTypeTime>();
            else
                res = make_intrusive<DataTypeTime64>(type.scale);
            break;
        case Kind::Year:
            res = make_intrusive<DataTypeUInt16>();
            break;
        case Kind::Binary:
            if (type.length > 0)
                res = make_intrusive<DataTypeFixedString>(type.length);
            else
                res = make_intrusive<DataTypeString>();
            break;
        case Kind::Bit:
            res = make_intrusive<DataTypeUInt64>();
            break;
        case Kind::Enum:
            /// The values of `ENUM` are kept as strings: the list of the values can be changed in MySQL at any time.
            if (nullable)
                return make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()));
            return make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
        case Kind::Vector:
            /// An array cannot be nullable: `NULL` is an empty array. Nothing else is an empty array: neither MySQL
            /// nor MariaDB stores a vector without elements (MySQL 9.7 and MariaDB 13.0 refuse it).
            return make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat32>());
        case Kind::UUID:
            res = make_intrusive<DataTypeUUID>();
            break;
        case Kind::Inet4:
            res = make_intrusive<DataTypeIPv4>();
            break;
        case Kind::Inet6:
            res = make_intrusive<DataTypeIPv6>();
            break;
        case Kind::Char:
        case Kind::VarChar:
        case Kind::Text:
        case Kind::VarBinary:
        case Kind::Blob:
        case Kind::Set:
        case Kind::JSON:
        case Kind::Geometry:
            res = make_intrusive<DataTypeString>();
            break;
    }

    if (nullable)
        res = make_intrusive<DataTypeNullable>(res);
    return res;
}

String findForeignKeyAction(std::string_view table_definition)
{
    static constexpr std::string_view actions[] =
    {
        "ON DELETE CASCADE", "ON DELETE SET NULL", "ON DELETE SET DEFAULT",
        "ON UPDATE CASCADE", "ON UPDATE SET NULL", "ON UPDATE SET DEFAULT",
    };

    size_t pos = 0;
    while (pos < table_definition.size())
    {
        size_t end = table_definition.find('\n', pos);
        if (end == std::string_view::npos)
            end = table_definition.size();
        std::string_view line = table_definition.substr(pos, end - pos);
        pos = end + 1;

        /// The lines of the foreign keys: `CONSTRAINT name FOREIGN KEY (columns) REFERENCES table (columns) rules`.
        while (!line.empty() && line.front() == ' ')
            line.remove_prefix(1);
        if (!line.starts_with("CONSTRAINT ") || !line.contains(" FOREIGN KEY "))
            continue;

        /// The names are in quotes: the rules are after the last one.
        const size_t last_quote = line.find_last_of("`\"");
        const std::string_view rules = last_quote == std::string_view::npos ? line : line.substr(last_quote);
        for (const auto & action : actions)
            if (rules.contains(action))
                return String(action);
    }

    return {};
}

}

}
