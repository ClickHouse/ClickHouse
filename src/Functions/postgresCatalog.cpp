#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/Context.h>
#include <Common/DateLUT.h>
#include <Common/assert_cast.h>

#include <Common/config_version.h>
#include <Common/DateLUTImpl.h>

#include <Poco/String.h>

#include <fmt/format.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int ILLEGAL_COLUMN;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int UNKNOWN_SETTING;
}

namespace
{

/// PostgreSQL encodes the length of a variable-length header in the low bytes of a type modifier and
/// offsets the whole modifier by `VARHDRSZ` (4). A modifier of -1 means "unspecified".
constexpr Int64 VARHDRSZ = 4;

/// Render a `numeric` type name, decoding the precision and scale carried in the type modifier. PostgreSQL
/// encodes them as `((precision << 16) | scale) + VARHDRSZ`. A modifier below `VARHDRSZ` (in particular the
/// default -1) means no precision was specified, so the bare name is used.
String pgFormatNumeric(Int64 typmod)
{
    if (typmod < VARHDRSZ)
        return "numeric";
    const Int64 tm = typmod - VARHDRSZ;
    const Int64 precision = (tm >> 16) & 0xFFFF;
    const Int64 scale = tm & 0xFFFF;
    return fmt::format("numeric({},{})", precision, scale);
}

/// Render a `timestamp` type name, decoding the fractional-second precision carried in the type modifier.
/// PostgreSQL stores the precision (0..6) directly in the modifier for the time types; a negative modifier
/// (in particular the default -1) means no precision was specified, so the bare name is used. This is what
/// lets a self-connected `DateTime` / `DateTime64(p)` round-trip through schema inference in
/// `fetchPostgreSQLTableStructure` instead of collapsing to `DateTime64(6)`.
String pgFormatTimestamp(Int64 typmod, const char * suffix)
{
    if (typmod < 0)
        return fmt::format("timestamp {}", suffix);
    return fmt::format("timestamp({}) {}", typmod, suffix);
}

/// Render the name of the blank-padded character type (OID 1042). PostgreSQL prints `character(n)` when
/// a length is given: the modifier is the length plus `VARHDRSZ`. Without a length it does not print
/// `character`, which by the SQL standard means `character(1)`: a modifier of -1 gives `bpchar`, and only
/// a `NULL` modifier, which says nothing about the length, gives the bare `character`.
String pgFormatBlankPaddedCharacter(std::optional<Int64> typmod)
{
    if (!typmod)
        return "character";
    if (*typmod < 0)
        return "bpchar";
    if (*typmod <= VARHDRSZ)
        return "character";
    return fmt::format("character({})", *typmod - VARHDRSZ);
}

/// PostgreSQL type OID -> human readable name, in the spelling produced by PostgreSQL's `format_type`.
/// The set mirrors the built-in types advertised by ClickHouse's `pg_type` emulation (see PostgreSQLHandler).
/// Unknown OIDs are rendered as `text`, matching how the counterpart mapping in
/// `convertPostgreSQLDataType` treats unrecognised type names (they become `String`).
/// The type modifier is honoured for `numeric`, where it carries the precision and scale: this is what
/// lets a self-connected `Decimal(p, s)` (and wide integer types encoded as `numeric(p, 0)`) round-trip
/// through schema inference in `fetchPostgreSQLTableStructure` instead of collapsing to bare `numeric`.
/// It is likewise honoured for `timestamp`, where it carries the fractional-second precision.
/// Array types are rendered as `<element>[]` (regardless of the number of dimensions, which PostgreSQL
/// carries separately in `attndims`); for a `numeric` array the modifier applies to the element type, so
/// e.g. `numeric(20, 0)[]` round-trips back to `Array(Decimal(20, 0))`.
/// A `NULL` type modifier is the same as -1 for every type except the blank-padded character type.
/// The OIDs are the ones of PostgreSQL's `pg_type.dat`. The OID that follows the OID of a range type
/// there is the array of that range type; the multirange types have OIDs of their own (4451, 4532 - 4536).
String pgFormatType(Int64 oid, std::optional<Int64> typmod_or_null)
{
    const Int64 typmod = typmod_or_null.value_or(-1);
    switch (oid)
    {
        case 16: return "boolean";
        case 17: return "bytea";
        /// The internal one-byte type, which PostgreSQL prints in quotes to tell it from `character`.
        case 18: return "\"char\"";
        case 19: return "name";
        case 20: return "bigint";
        case 21: return "smallint";
        case 23: return "integer";
        case 25: return "text";
        case 26: return "oid";
        case 700: return "real";
        case 701: return "double precision";
        case 1042: return pgFormatBlankPaddedCharacter(typmod_or_null);
        case 1043: return "character varying";
        case 1082: return "date";
        case 1114: return pgFormatTimestamp(typmod, "without time zone");
        case 1184: return pgFormatTimestamp(typmod, "with time zone");
        case 1700: return pgFormatNumeric(typmod);
        case 2950: return "uuid";
        case 3904: return "int4range";
        case 3906: return "numrange";
        case 3908: return "tsrange";
        case 3910: return "tstzrange";
        case 3912: return "daterange";
        case 3926: return "int8range";
        case 4451: return "int4multirange";
        case 4532: return "nummultirange";
        case 4533: return "tsmultirange";
        case 4534: return "tstzmultirange";
        case 4535: return "datemultirange";
        case 4536: return "int8multirange";
        case 40000: return "mood";

        /// Array types (element OID + "[]").
        case 1000: return "boolean[]";
        case 1005: return "smallint[]";
        case 1007: return "integer[]";
        case 1009: return "text[]";
        case 1016: return "bigint[]";
        case 1021: return "real[]";
        case 1022: return "double precision[]";
        case 1115: return pgFormatTimestamp(typmod, "without time zone") + "[]";
        case 1182: return "date[]";
        case 1231: return pgFormatNumeric(typmod) + "[]";
        case 2951: return "uuid[]";
        case 3905: return "int4range[]";
        case 3907: return "numrange[]";
        case 3909: return "tsrange[]";
        case 3911: return "tstzrange[]";
        case 3913: return "daterange[]";
        case 3927: return "int8range[]";

        default: return "text";
    }
}

/// `format_type(type_oid, typemod)` - PostgreSQL compatibility function.
/// Returns the SQL name of a type given its OID, honouring the type modifier where PostgreSQL does
/// (the `numeric` precision and scale, the `timestamp` fractional-second precision).
/// Provided so that ClickHouse's PostgreSQL wire protocol can answer the catalog-introspection
/// queries issued by libpq/pqxx clients - in particular by ClickHouse itself when the `postgresql`
/// table function or engine points at another ClickHouse instance.
/// As in PostgreSQL, the function is not strict: a `NULL` type modifier means that no specific modifier
/// is known (the same as `-1`, except for the blank-padded character type, see `pgFormatBlankPaddedCharacter`),
/// so `format_type(t.oid, NULL)` renders the base type name, and only a `NULL` type OID gives `NULL`.
class FunctionFormatType final : public IFunction
{
public:
    static constexpr auto name = "format_type";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionFormatType>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const auto is_integer_or_null = [](const DataTypePtr & type)
        {
            const auto nested = removeNullable(type);
            return isInteger(nested) || isNothing(nested);
        };

        if (!is_integer_or_null(arguments[0]))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument of function {} must be an integer type OID, got {}",
                getName(), arguments[0]->getName());

        if (!is_integer_or_null(arguments[1]))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Second argument of function {} must be an integer type modifier, got {}",
                getName(), arguments[1]->getName());

        if (arguments[0]->isNullable() || isNothing(arguments[0]))
            return makeNullable(std::make_shared<DataTypeString>());
        return std::make_shared<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        /// The values of an argument and its null map; no values at all for an argument that is always `NULL`.
        struct Argument
        {
            ColumnPtr full_column;
            const IColumn * values = nullptr;
            std::optional<NullMapView> null_map;

            [[nodiscard]] bool isNull(size_t row) const { return !values || (null_map && (*null_map)[row]); }
        };

        const auto unwrap = [](const ColumnWithTypeAndName & argument)
        {
            Argument result;
            result.full_column = argument.column->convertToFullColumnIfConst();
            if (isNothing(removeNullable(argument.type)))
                return result;
            result.values = result.full_column.get();
            if (const auto * nullable = checkAndGetColumn<ColumnNullable>(result.values))
            {
                result.values = &nullable->getNestedColumn();
                result.null_map = nullable->tryGetNullMapData();
            }
            return result;
        };

        const Argument oid = unwrap(arguments[0]);
        const Argument typmod = unwrap(arguments[1]);

        auto result = ColumnString::create();
        result->reserve(input_rows_count);
        auto null_map = ColumnUInt8::create(input_rows_count, static_cast<UInt8>(0));
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            if (oid.isNull(i))
            {
                result->insertDefault();
                null_map->getData()[i] = 1;
                continue;
            }

            std::optional<Int64> type_modifier;
            if (!typmod.isNull(i))
                type_modifier = typmod.values->getInt(i);
            const String type_name = pgFormatType(oid.values->getInt(i), type_modifier);
            result->insertData(type_name.data(), type_name.size());
        }

        if (result_type->isNullable())
            return ColumnNullable::create(std::move(result), std::move(null_map));
        return result;
    }
};

/// Render a schema name as one element of a PostgreSQL `search_path`.
///
/// `search_path` is not an arbitrary string: PostgreSQL parses it as a comma-separated list of
/// identifiers, down-casing every element that is not double-quoted and splitting on every comma that
/// is not inside quotes. A ClickHouse database name is under no such restriction, so a name that is not
/// already a valid unquoted identifier - `Mixed Case`, `a,b`, `1st`, `$user` - has to be quoted, or a
/// client that resolves unqualified names through `search_path` would look in a different schema than
/// the one `current_schema()` reports and the server itself uses. Inside the quotes a `"` is doubled,
/// as in PostgreSQL's `quote_ident`.
String quoteSearchPathElement(const String & name)
{
    /// An unquoted identifier is a lowercase letter or `_` followed by lowercase letters, digits, `_`
    /// or `$`. Anything else (including an empty name and any non-ASCII byte, whose case folding is
    /// encoding-dependent) is quoted.
    bool needs_quoting = name.empty();
    for (size_t i = 0; !needs_quoting && i < name.size(); ++i)
    {
        const char c = name[i];
        const bool lowercase_letter = c >= 'a' && c <= 'z';
        const bool digit = c >= '0' && c <= '9';
        needs_quoting = i == 0 ? !(lowercase_letter || c == '_') : !(lowercase_letter || digit || c == '_' || c == '$');
    }

    if (!needs_quoting)
        return name;

    String result;
    result.reserve(name.size() + 2);
    result += '"';
    for (const char c : name)
    {
        if (c == '"')
            result += '"';
        result += c;
    }
    result += '"';
    return result;
}

/// `current_setting(name [, missing_ok])` - PostgreSQL compatibility function.
/// Returns the textual value of a run-time configuration parameter (GUC). Only a small set of the
/// read-only parameters that clients probe during introspection is emulated. For an unknown
/// parameter the function throws, unless `missing_ok` is `true`, in which case it returns `NULL`
/// (matching PostgreSQL, which lets a client distinguish an absent parameter from one whose value is
/// the empty string via `IS NULL` / `COALESCE`). The return type is therefore `Nullable(String)`.
class FunctionCurrentSetting final : public IFunction
{
public:
    static constexpr auto name = "current_setting";
    static FunctionPtr create(ContextPtr context)
    {
        /// The effective timezone of the query, as the `timezone` function reports it: `DateLUT::instance`
        /// resolves the `session_timezone` setting of the current query context and falls back to the
        /// server timezone when it is not set. Capturing a constant here is what `timezone` does too.
        return std::make_shared<FunctionCurrentSetting>(context->getCurrentDatabase(), String(DateLUT::instance().getTimeZone()));
    }

    FunctionCurrentSetting(String current_database_, String current_timezone_)
        : current_database(std::move(current_database_)), current_timezone(std::move(current_timezone_))
    {
    }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 1}; }
    /// The result depends on the session: the current database (`search_path`) and the effective
    /// timezone (which follows the `session_timezone` setting).
    [[nodiscard]] bool isDeterministic() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments.empty() || arguments.size() > 2)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} requires 1 or 2 arguments: current_setting(name [, missing_ok])", getName());

        if (!isString(arguments[0]))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument of function {} must be a constant string", getName());

        return std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>());
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const ColumnConst * name_column = checkAndGetColumnConst<ColumnString>(arguments[0].column.get());
        if (!name_column)
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "First argument of function {} must be a constant string", getName());

        bool missing_ok = false;
        if (arguments.size() == 2)
        {
            const ColumnConst * missing_ok_column = checkAndGetColumnConst<ColumnUInt8>(arguments[1].column.get());
            if (!missing_ok_column)
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Second argument of function {} must be a constant boolean", getName());
            missing_ok = missing_ok_column->getValue<UInt8>() != 0;
        }

        const String setting_name = Poco::toLower(name_column->getValue<String>());

        auto result_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeString>());

        String value;
        if (!lookup(setting_name, value))
        {
            if (!missing_ok)
                throw Exception(
                    ErrorCodes::UNKNOWN_SETTING, "Unrecognized configuration parameter \"{}\"", name_column->getValue<String>());

            /// `missing_ok` is `true`: an absent parameter is reported as `NULL`, not an empty string.
            return result_type->createColumnConst(input_rows_count, Field());
        }

        return result_type->createColumnConst(input_rows_count, Field(value));
    }

private:
    bool lookup(const String & setting_name, String & value) const
    {
        if (setting_name == "server_version")
            value = VERSION_STRING;
        else if (setting_name == "server_version_num")
            value = "120000"; /// Behave like a modern (>= 12) PostgreSQL so clients take the current code path.
        else if (setting_name == "server_encoding" || setting_name == "client_encoding")
            value = "UTF8";
        else if (setting_name == "standard_conforming_strings" || setting_name == "integer_datetimes")
            value = "on";
        else if (setting_name == "datestyle")
            value = "ISO, MDY";
        else if (setting_name == "timezone")
            value = current_timezone;
        else if (setting_name == "search_path")
            /// Unqualified table names resolve in the connected database (`current_schema()` is
            /// `currentDatabase`), so report exactly that - not PostgreSQL's default `public`. A client
            /// that discovers the default schema through this function must arrive at the same place the
            /// server itself resolves unqualified names in, which is why the name is rendered as a
            /// `search_path` element rather than pasted in raw.
            value = quoteSearchPathElement(current_database);
        else
            return false;
        return true;
    }

    String current_database;
    String current_timezone;
};

/// `array_position(array, element)` - PostgreSQL compatibility function.
/// Returns the 1-based position of the first occurrence of `element` in `array`, or `NULL` when the
/// element does not occur (where ClickHouse's native `indexOf`, whose search this function reuses,
/// returns 0). Provided so that the schema-discovery query of `fetchPostgreSQLTableStructure` - which
/// resolves an unqualified table name through the schemas of the `search_path` in order, the way
/// PostgreSQL itself does - can run unchanged against ClickHouse's PostgreSQL wire protocol emulation.
/// PostgreSQL's `NULL` semantics are followed: a `NULL` element is a genuine search key that finds the
/// first `NULL` of the array (`array_position([NULL, 1], NULL)` is `1`), which requires opting out of
/// the common default-null shortcut of ClickHouse functions; `indexOf` underneath treats `NULL` as a
/// normal value. A `NULL` in place of the array yields `NULL`, as in PostgreSQL.
class FunctionArrayPosition final : public IFunction
{
public:
    static constexpr auto name = "array_position";

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionArrayPosition>(FunctionFactory::instance().get("indexOf", context));
    }

    explicit FunctionArrayPosition(FunctionOverloadResolverPtr index_of_) : index_of(std::move(index_of_)) {}

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    /// The default-null wrapper would short-circuit a `NULL` element to `NULL`, but in PostgreSQL a
    /// `NULL` element searches for the first `NULL` of the array. `indexOf` handles `NULL` arguments
    /// itself; the only `NULL` this function has to produce is for a `NULL` array.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// A literal `NULL` array (`Nullable` cannot wrap `Array`, so `Nullable(Nothing)` is the only
        /// nullable shape the array argument can take) is handled here; the rest of the argument
        /// validation is delegated to `indexOf`, which throws for a non-array first argument or an
        /// element type incomparable with the array elements.
        if (isNothing(removeNullable(arguments[0].type)))
            return std::make_shared<DataTypeNullable>(std::make_shared<DataTypeUInt64>());

        return std::make_shared<DataTypeNullable>(index_of->build(arguments)->getResultType());
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        /// A literal `NULL` array: the result is all-`NULL`.
        if (isNothing(removeNullable(arguments[0].type)))
            return result_type->createColumnConst(input_rows_count, Field())->convertToFullColumnIfConst();

        auto index_of_base = index_of->build(arguments);
        ColumnPtr positions = index_of_base->execute(arguments, index_of_base->getResultType(), input_rows_count, /* dry_run = */ false);
        positions = positions->convertToFullColumnIfConst();

        const auto & positions_data = assert_cast<const ColumnUInt64 &>(*positions).getData();
        auto null_map = ColumnUInt8::create(input_rows_count);
        auto & null_map_data = null_map->getData();
        for (size_t i = 0; i < input_rows_count; ++i)
            null_map_data[i] = positions_data[i] == 0 ? 1 : 0;

        return ColumnNullable::create(positions, std::move(null_map));
    }

private:
    FunctionOverloadResolverPtr index_of;
};

}

REGISTER_FUNCTION(PostgresCatalog)
{
    factory.registerFunction<FunctionFormatType>(FunctionDocumentation{
        .description = "PostgreSQL compatibility function. Returns the SQL name of a type given its OID. "
                       "For `numeric` the type modifier is decoded into the precision and scale "
                       "(`numeric(p, s)`); for every other type the modifier is ignored. "
                       "A `NULL` type modifier means that no modifier is known, as `-1` does, and a `NULL` type OID gives `NULL`.",
        .syntax = "format_type(type_oid, typemod)",
        .arguments = {{"type_oid", "The type OID.", {"(U)Int*"}}, {"typemod", "The type modifier, or `NULL`.", {"(U)Int*", "NULL"}}},
        .returned_value = {"The SQL name of the type.", {"String"}},
        .examples = {{"Example", "SELECT format_type(23, -1)", "integer"}},
        .introduced_in = {26, 8},
        .category = FunctionDocumentation::Category::Other});

    factory.registerFunction<FunctionCurrentSetting>(FunctionDocumentation{
        .description = "PostgreSQL compatibility function. Returns the value of a run-time configuration parameter. "
                       "Only a small set of read-only parameters used for client introspection is emulated.",
        .syntax = "current_setting(name [, missing_ok])",
        .arguments
        = {{"name", "The configuration parameter name.", {"String"}}, {"missing_ok", "Return `NULL` instead of throwing for an unknown parameter.", {"UInt8"}}},
        .returned_value = {"The value of the configuration parameter, or `NULL` for an unknown parameter when `missing_ok` is true.", {"Nullable(String)"}},
        .examples = {{"Example", "SELECT current_setting('server_version_num')", "120000"}},
        .introduced_in = {26, 8},
        .category = FunctionDocumentation::Category::Other});

    factory.registerFunction<FunctionArrayPosition>(FunctionDocumentation{
        .description = "PostgreSQL compatibility function. Returns the 1-based position of the first occurrence of the "
                       "element in the array, or `NULL` when the element does not occur. "
                       "A `NULL` element searches for the first `NULL` of the array, as in PostgreSQL. "
                       "The native ClickHouse counterpart is `indexOf`, which returns 0 instead of `NULL`.",
        .syntax = "array_position(array, element)",
        .arguments = {{"array", "The array to search.", {"Array(T)"}}, {"element", "The element to search for.", {"Any"}}},
        .returned_value = {"The 1-based position of the first occurrence, or `NULL` when the element does not occur.", {"Nullable(UInt64)"}},
        .examples = {{"Example", "SELECT array_position(['a', 'b'], 'b')", "2"}},
        .introduced_in = {26, 8},
        .category = FunctionDocumentation::Category::Array});
}

}
