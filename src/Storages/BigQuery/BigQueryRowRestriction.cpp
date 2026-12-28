#include <Storages/BigQuery/BigQueryRowRestriction.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Interpreters/convertFieldToType.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Common/DateLUTImpl.h>
#include <Common/assert_cast.h>
#include <Common/isValidUTF8.h>

#include <cmath>
#include <optional>

namespace DB
{

namespace Setting
{
    extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
}

namespace
{

/// The server limits a row restriction to 1 MB. A restriction that is larger than this is not sent at all
/// (leaving a part of it out would be correct too, but which part to keep is a guess).
constexpr size_t MAX_ROW_RESTRICTION_LENGTH = 512 * 1024;
/// A longer string constant is not worth sending, and a longer `IN` list is better filtered locally.
constexpr size_t MAX_STRING_LITERAL_LENGTH = 16 * 1024;
constexpr size_t MAX_PUSHED_DOWN_SET_SIZE = 1000;

/// The range of the values of `DateTime64`, in seconds: what is outside it has no text representation to send.
constexpr Int64 MIN_DATETIME64_SECONDS = -2208988800LL; /// 1900-01-01 00:00:00
constexpr Int64 MAX_DATETIME64_SECONDS = 10413791999LL; /// 2299-12-31 23:59:59

/// How many digits before the decimal point a literal of `NUMERIC` and of `BIGNUMERIC` can have.
constexpr size_t MAX_NUMERIC_INTEGER_DIGITS = 29;
constexpr size_t MAX_BIGNUMERIC_INTEGER_DIGITS = 38;

/// A column a condition can be pushed down on: a top-level column that is not an array.
struct ResolvedColumn
{
    const BigQueryField * field = nullptr;
    /// The name of the column in the dialect of BigQuery.
    String identifier;
    /// The ClickHouse type its values are compared as, without `Nullable`.
    DataTypePtr cmp_type;
};

/// Only the names that need no escaping are pushed down. They are quoted anyway: a column may be named with a
/// reserved word, such as `From`.
bool isPlainIdentifier(const String & name)
{
    if (name.empty() || isNumericASCII(name.front()))
        return false;
    for (char c : name)
        if (!isWordCharASCII(c))
            return false;
    return true;
}

/// The types whose comparison with a constant means the same in ClickHouse and in BigQuery:
/// - `BYTES`, `TIME`, `GEOGRAPHY`, `JSON`, `INTERVAL`, `RANGE` and `RECORD` are either not comparable in BigQuery or
///   rarely filtered by, and are not worth the risk of a difference;
/// - a `STRING` with a collation compares by the collation (for example, case-insensitively) in BigQuery,
///   and by bytes in ClickHouse.
bool isComparable(const BigQueryField & field)
{
    switch (field.type)
    {
        case BigQueryField::Type::Integer:
        case BigQueryField::Type::Float:
        case BigQueryField::Type::Boolean:
        case BigQueryField::Type::Timestamp:
        case BigQueryField::Type::Date:
        case BigQueryField::Type::DateTime:
        case BigQueryField::Type::Numeric:
        case BigQueryField::Type::BigNumeric:
            return true;
        case BigQueryField::Type::String:
            return field.collation.empty();
        default:
            return false;
    }
}

/// A comparison of a column with a constant of another kind of type (a date with a time, a decimal with a
/// floating-point number, a number with a string) converts one of them by rules that BigQuery does not share:
/// which time zone a date becomes a time in, which side is rounded. Only a constant of the kind of the column
/// is pushed down, and it is then converted to the type of the column exactly or not at all.
bool isConstantOfColumnKind(const IDataType & constant_type, BigQueryField::Type column_type)
{
    const WhichDataType which(constant_type);
    const bool is_plain_integer = which.isInteger() && !isBool(constant_type.getPtr());
    switch (column_type)
    {
        case BigQueryField::Type::Integer:
            return is_plain_integer;
        case BigQueryField::Type::Float:
            return is_plain_integer || which.isFloat();
        case BigQueryField::Type::Boolean:
            return which.isInteger();
        case BigQueryField::Type::String:
            return which.isString();
        case BigQueryField::Type::Date:
            return which.isDate() || which.isDate32();
        case BigQueryField::Type::Timestamp:
        case BigQueryField::Type::DateTime:
            return which.isDateTime() || which.isDateTime64();
        case BigQueryField::Type::Numeric:
        case BigQueryField::Type::BigNumeric:
            return is_plain_integer || which.isDecimal();
        default:
            return false;
    }
}

String quoteString(const String & value)
{
    static constexpr char hex_digits[] = "0123456789abcdef";
    String result;
    result.reserve(value.size() + 2);
    result.push_back('\'');
    for (char c : value)
    {
        const auto byte = static_cast<unsigned char>(c);
        if (c == '\\' || c == '\'')
        {
            result.push_back('\\');
            result.push_back(c);
        }
        else if (byte < 0x20 || byte == 0x7F)
        {
            /// A quoted string cannot span lines, and the other control characters are escaped for the same reason.
            /// In a string literal, this escape sequence is the code point, which is the same as the byte below 0x80.
            result.append("\\x");
            result.push_back(hex_digits[byte >> 4]);
            result.push_back(hex_digits[byte & 0xF]);
        }
        else
            result.push_back(c);
    }
    result.push_back('\'');
    return result;
}

class RowRestrictionBuilder
{
public:
    RowRestrictionBuilder(const BigQueryFields & fields_, const ContextPtr & context)
        : fields(fields_)
        , comparison_format_settings(getFormatSettings(context))
    {
        /// A string constant compared with a column of another type is parsed the way the comparison parses it.
        comparison_format_settings.date_time_input_format = context->getSettingsRef()[Setting::cast_string_to_date_time_mode];
    }

    /// The condition for `node`, or nothing if it cannot be translated. With `allow_widening`, the result may accept
    /// more rows than `node` does (it is used in a position where that only lets more rows through). Without it,
    /// the result is true for exactly the rows `node` is true for, and false for exactly the rows `node` is false
    /// for; where `node` is NULL, the result may be any of the three. That is enough under `NOT`, `AND` and `OR`:
    /// in the three-valued logic, which both systems follow, an expression that is true while one of its
    /// arguments is NULL stays true whatever that argument is replaced with.
    [[nodiscard]] std::optional<String> convert(const RPNBuilderTreeNode & node, bool allow_widening) const
    {
        if (node.isConstant())
            return {};

        if (node.isFunction())
        {
            auto function_node = node.toFunctionNode();
            const String name = function_node.getFunctionName();
            if (name == "and")
                return convertAnd(function_node, allow_widening);
            if (name == "or")
                return convertOr(function_node, allow_widening);
            if (name == "not")
                return convertNot(function_node);
            if (name == "equals" || name == "notEquals" || name == "less" || name == "lessOrEquals" || name == "greater"
                || name == "greaterOrEquals")
                return convertComparison(function_node, name);
            if (name == "isNull" || name == "isNotNull")
                return convertNullCheck(function_node, name == "isNull");
            /// The comparisons of a string with the empty string reach this place as these functions.
            if (name == "empty" || name == "notEmpty")
                return convertEmptyCheck(function_node, name == "empty");
            /// `nullIn` and `notNullIn` (`transform_null_in`) are absent on purpose: they match NULL with NULL.
            if (name == "in" || name == "globalIn")
                return convertIn(function_node, /*negated*/ false, allow_widening);
            if (name == "notIn" || name == "globalNotIn")
                return convertIn(function_node, /*negated*/ true, allow_widening);
            return {};
        }

        /// A `BOOL` column is a condition by itself. For another type ClickHouse tests whether the value is not
        /// zero, which is not a condition in BigQuery.
        auto column = resolveColumn(node);
        if (!column || column->field->type != BigQueryField::Type::Boolean)
            return {};
        return column->identifier;
    }

private:
    [[nodiscard]] std::optional<ResolvedColumn> resolveColumn(const RPNBuilderTreeNode & node) const
    {
        const auto * dag_node = node.getDAGNode()->getWithoutAlias();
        if (dag_node->type != ActionsDAG::ActionType::INPUT)
            return {};

        const auto * field = findBigQueryField(fields, dag_node->result_name);
        /// A column that the query reads as another type than its field is mapped to, if there is ever such a
        /// thing, is not what the server compares.
        if (!field || field->repeated || !isPlainIdentifier(field->name) || !dag_node->result_type
            || !dag_node->result_type->equals(*field->data_type))
            return {};

        /// The constants are converted to the type of the column in the query, not to the type of the field: the
        /// two are equal, but a `DateTime64` of the table may be declared with another time zone than UTC, and
        /// then it is the time zone that ClickHouse parses a string constant in. The values are the same points
        /// in time in both, so a literal made of a converted constant means the same in BigQuery.
        return ResolvedColumn{
            .field = field, .identifier = "`" + field->name + "`", .cmp_type = removeNullable(dag_node->result_type)};
    }

    /// The literal of `value` for a comparison with `column`, or nothing if the comparison cannot be pushed down.
    /// `is_float_zero` is set for a zero of a `FLOAT64` column.
    [[nodiscard]] std::optional<String> makeLiteral(const ResolvedColumn & column, Field value, DataTypePtr value_type, bool * is_float_zero = nullptr) const
    {
        if (is_float_zero)
            *is_float_zero = false;

        /// A comparison with NULL matches nothing; there is no literal to build.
        if (value.isNull() || !isComparable(*column.field))
            return {};

        const DataTypePtr constant_type = value_type ? removeLowCardinalityAndNullable(value_type) : nullptr;
        const bool is_string_column = column.field->type == BigQueryField::Type::String;

        /// A `FixedString` constant compares with zero padding, and a string column is not compared as strings
        /// with a constant of another type.
        if (constant_type && (isFixedString(constant_type) || (is_string_column && !isString(constant_type))))
            return {};

        /// A string constant compared with a column of another type is parsed the way the comparison parses it.
        /// A string the comparison cannot parse is not pushed down.
        if (constant_type && isString(constant_type) && !is_string_column)
        {
            value = tryConvertFieldToType(value, *column.cmp_type, constant_type.get(), comparison_format_settings);
            if (value.isNull())
                return {};
            value_type = column.cmp_type;
        }
        else if (constant_type && !isConstantOfColumnKind(*constant_type, column.field->type))
            return {};

        /// ClickHouse compares a decimal or a temporal column with a floating-point constant as `Float64`, which
        /// rounds the values of the column: `0.4999999999999999999999 >= 0.5` holds there. BigQuery would compare
        /// the exact values and reject such a row.
        if (value.getType() == Field::Types::Float64 && column.field->type != BigQueryField::Type::Float)
            return {};

        /// A decimal column is compared with an integer constant exactly, whatever the precision of the column is,
        /// and an integer is a valid literal of both decimal types of BigQuery (it has at most 20 digits).
        const bool is_decimal_column
            = column.field->type == BigQueryField::Type::Numeric || column.field->type == BigQueryField::Type::BigNumeric;
        if (is_decimal_column && (value.getType() == Field::Types::Int64 || value.getType() == Field::Types::UInt64))
            return fmt::format(
                "{} '{}'",
                column.field->type == BigQueryField::Type::Numeric ? "NUMERIC" : "BIGNUMERIC",
                value.getType() == Field::Types::Int64 ? toString(value.safeGet<Int64>()) : toString(value.safeGet<UInt64>()));

        Field converted = value;
        if (!value_type || !removeLowCardinalityAndNullable(value_type)->equals(*column.cmp_type))
        {
            /// Exact: the value converts without loss or not at all. A rounded bound, or a timestamp cut down to its
            /// date, would change which rows the comparison matches.
            converted = tryConvertFieldToTypeExact(value, *column.cmp_type, value_type.get());
            if (converted.isNull())
                return {};
        }

        switch (column.field->type)
        {
            case BigQueryField::Type::Integer:
            {
                if (converted.getType() == Field::Types::Int64)
                    return toString(converted.safeGet<Int64>());
                if (converted.getType() == Field::Types::UInt64 && converted.safeGet<UInt64>() <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                    return toString(converted.safeGet<UInt64>());
                return {};
            }
            case BigQueryField::Type::Float:
            {
                if (converted.getType() != Field::Types::Float64)
                    return {};
                const Float64 float_value = converted.safeGet<Float64>();
                /// A comparison with NaN is not worth pushing down, and an infinity has no literal.
                if (!std::isfinite(float_value))
                    return {};
                if (float_value == 0 && is_float_zero)
                    *is_float_zero = true;
                /// The shortest text that reads back as the same value, which may look like an integer or use an
                /// exponent; the cast takes all the forms.
                return fmt::format("CAST('{}' AS FLOAT64)", toString(float_value));
            }
            case BigQueryField::Type::Boolean:
            {
                UInt64 bool_value = 0;
                if (converted.getType() == Field::Types::Bool)
                    bool_value = converted.safeGet<bool>();
                else if (converted.getType() == Field::Types::UInt64)
                    bool_value = converted.safeGet<UInt64>();
                else
                    return {};
                /// A `Bool` holds 0 or 1 only; another value is equal to none of them.
                if (bool_value > 1)
                    return {};
                return bool_value ? "TRUE" : "FALSE";
            }
            case BigQueryField::Type::String:
            {
                if (converted.getType() != Field::Types::String)
                    return {};
                const auto & string_value = converted.safeGet<String>();
                /// A `STRING` of BigQuery is valid UTF-8, and its comparison by code points orders the values as
                /// the comparison by bytes does. A constant that is not valid UTF-8 has no literal.
                if (string_value.size() > MAX_STRING_LITERAL_LENGTH || string_value.contains('\0')
                    || (!string_value.empty()
                        && !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(string_value.data()), string_value.size())))
                    return {};
                return quoteString(string_value);
            }
            case BigQueryField::Type::Date:
            {
                /// `Date32` is a number of days in an `Int64` field.
                if (converted.getType() != Field::Types::Int64)
                    return {};
                WriteBufferFromOwnString out;
                writeDateText(ExtendedDayNum(static_cast<Int32>(converted.safeGet<Int64>())), out);
                return fmt::format("DATE '{}'", out.str());
            }
            case BigQueryField::Type::Timestamp:
            case BigQueryField::Type::DateTime:
            {
                /// `DateTime64(6, 'UTC')` is a number of microseconds.
                if (converted.getType() != Field::Types::Decimal64)
                    return {};
                const auto & decimal = converted.safeGet<DecimalField<Decimal64>>();
                if (decimal.getScale() != 6)
                    return {};
                const Int64 ticks = decimal.getValue().value;
                /// Rounded down, without negating a value that may be the minimum of the type.
                const Int64 seconds = ticks / 1'000'000 - (ticks % 1'000'000 < 0 ? 1 : 0);
                if (seconds < MIN_DATETIME64_SECONDS || seconds > MAX_DATETIME64_SECONDS)
                    return {};
                /// A `TIMESTAMP` is written in UTC, a `DATETIME` as the civil time in the column's time zone. Where that
                /// zone's offset changes, local times are skipped or repeated, so the literal would not select the same rows.
                const bool is_timestamp = column.field->type == BigQueryField::Type::Timestamp;
                const auto & datetime_type = assert_cast<const DataTypeDateTime64 &>(*column.cmp_type);
                const auto & time_zone = is_timestamp ? DateLUT::instance("UTC")
                    : (datetime_type.hasExplicitTimeZone() ? datetime_type.getTimeZone() : DateLUT::instance());
                if (!time_zone.hasFixedOffset())
                    return {};
                WriteBufferFromOwnString out;
                writeDateTimeText(DateTime64(ticks), 6, out, time_zone);
                if (is_timestamp)
                    return fmt::format("TIMESTAMP '{}+00'", out.str());
                return fmt::format("DATETIME '{}'", out.str());
            }
            case BigQueryField::Type::Numeric:
            case BigQueryField::Type::BigNumeric:
            {
                /// The value in the type of the column, as text.
                auto holder = column.cmp_type->createColumn();
                holder->insert(converted);
                WriteBufferFromOwnString out;
                column.cmp_type->getDefaultSerialization()->serializeText(*holder, 0, out, getDefaultFormatSettings());
                const String text = out.str();

                /// A decimal of ClickHouse holds every value of its underlying integer, which may have more digits
                /// than the type of BigQuery has, and BigQuery refuses a literal out of the range of its type.
                const bool is_numeric = column.field->type == BigQueryField::Type::Numeric;
                std::string_view digits = text;
                if (digits.starts_with('-'))
                    digits.remove_prefix(1);
                const size_t integer_digits = std::min(digits.find('.'), digits.size());
                if (integer_digits > (is_numeric ? MAX_NUMERIC_INTEGER_DIGITS : MAX_BIGNUMERIC_INTEGER_DIGITS))
                    return {};

                return fmt::format("{} '{}'", is_numeric ? "NUMERIC" : "BIGNUMERIC", text);
            }
            default:
                return {};
        }
    }

    [[nodiscard]] std::optional<String> convertAnd(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const
    {
        /// Dropping a conjunct only lets more rows through, so a partially translated AND is still sound where
        /// widening is allowed.
        String result;
        for (size_t i = 0, size = node.getArgumentsSize(); i < size; ++i)
        {
            auto child = convert(node.getArgumentAt(i), allow_widening);
            if (!child)
            {
                if (allow_widening)
                    continue;
                return {};
            }
            if (!result.empty())
                result += " AND ";
            result += "(" + *child + ")";
        }
        if (result.empty())
            return {};
        return result;
    }

    [[nodiscard]] std::optional<String> convertOr(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const
    {
        /// Dropping a disjunct would lose rows, so every one has to translate. Each may itself be widened: a wider
        /// disjunct only widens the OR.
        String result;
        for (size_t i = 0, size = node.getArgumentsSize(); i < size; ++i)
        {
            auto child = convert(node.getArgumentAt(i), allow_widening);
            if (!child)
                return {};
            if (!result.empty())
                result += " OR ";
            result += "(" + *child + ")";
        }
        if (result.empty())
            return {};
        return result;
    }

    [[nodiscard]] std::optional<String> convertNot(const RPNBuilderFunctionTreeNode & node) const
    {
        if (node.getArgumentsSize() != 1)
            return {};
        /// NOT of a widened condition would lose rows, so below this point everything has to translate exactly.
        auto child = convert(node.getArgumentAt(0), /*allow_widening*/ false);
        if (!child)
            return {};
        return "NOT (" + *child + ")";
    }

    [[nodiscard]] std::optional<String> convertComparison(const RPNBuilderFunctionTreeNode & node, const String & function_name) const
    {
        if (node.getArgumentsSize() != 2)
            return {};

        auto lhs = node.getArgumentAt(0);
        auto rhs = node.getArgumentAt(1);

        Field value;
        DataTypePtr value_type;
        const RPNBuilderTreeNode * column_node = nullptr;
        bool mirrored = false;
        if (rhs.isConstant() && rhs.tryGetConstant(value, value_type))
            column_node = &lhs;
        else if (lhs.isConstant() && lhs.tryGetConstant(value, value_type))
        {
            column_node = &rhs;
            mirrored = true;
        }
        else
            return {};

        auto column = resolveColumn(*column_node);
        if (!column)
            return {};

        auto literal = makeLiteral(*column, value, value_type);
        if (!literal)
            return {};

        /// `5 < n` compares the same rows as `n > 5`.
        std::string_view op;
        if (function_name == "equals")
            op = "=";
        else if (function_name == "notEquals")
            op = "!=";
        else if (function_name == "less")
            op = mirrored ? ">" : "<";
        else if (function_name == "lessOrEquals")
            op = mirrored ? ">=" : "<=";
        else if (function_name == "greater")
            op = mirrored ? "<" : ">";
        else
            op = mirrored ? "<=" : ">=";

        return fmt::format("{} {} {}", column->identifier, op, *literal);
    }

    [[nodiscard]] std::optional<String> convertNullCheck(const RPNBuilderFunctionTreeNode & node, bool is_null) const
    {
        if (node.getArgumentsSize() != 1)
            return {};
        /// The values are not compared, so every type is suitable, except an array: there is no NULL array in
        /// ClickHouse, and a NULL array of BigQuery is read as an empty one (`resolveColumn` rejects arrays).
        auto column = resolveColumn(node.getArgumentAt(0));
        if (!column)
            return {};
        return column->identifier + (is_null ? " IS NULL" : " IS NOT NULL");
    }

    [[nodiscard]] std::optional<String> convertEmptyCheck(const RPNBuilderFunctionTreeNode & node, bool is_empty) const
    {
        if (node.getArgumentsSize() != 1)
            return {};
        /// Of a string only (`resolveColumn` rejects arrays). It is NULL for a NULL, as the comparison is.
        auto column = resolveColumn(node.getArgumentAt(0));
        if (!column || column->field->type != BigQueryField::Type::String || !isComparable(*column->field))
            return {};
        return column->identifier + (is_empty ? " = ''" : " != ''");
    }

    [[nodiscard]] std::optional<String> convertIn(const RPNBuilderFunctionTreeNode & node, bool negated, bool allow_widening) const
    {
        if (node.getArgumentsSize() != 2)
            return {};

        auto column = resolveColumn(node.getArgumentAt(0));
        if (!column)
            return {};

        /// Only a set that is already built is inspected: building one here would execute a subquery.
        auto future_set = node.getArgumentAt(1).tryGetPreparedSet();
        if (!future_set)
            return {};
        /// A set backed by a `Set` table can still grow while the query runs, and the `in` of the query sees the
        /// live set: a snapshot of it would reject rows that the filter accepts after a concurrent insert.
        if (future_set->isMutableDuringQuery())
            return {};
        auto built_set = future_set->get();
        if (!built_set)
            return {};
        if (built_set->getTotalRowCount() == 0 || built_set->getTotalRowCount() > MAX_PUSHED_DOWN_SET_SIZE)
            return {};

        auto prepared_set = future_set->buildOrderedSetInplace(node.getContext());
        if (!prepared_set || !prepared_set->hasExplicitSetElements())
            return {};

        const Columns set_elements = prepared_set->getSetElements();
        const DataTypes & set_types = prepared_set->getElementsTypes();
        /// Only the sets of one column: `(a, b) IN (...)` has no column to compare.
        if (set_elements.size() != 1 || set_types.size() != 1)
            return {};

        /// The set converts the column to the type of its keys, while the literals below convert the keys to the
        /// type of the column. The two agree only when the conversion of the column loses nothing, and a key that
        /// converts back exactly does not prove that: a numeric row `1` is looked up as the string `'1'` and misses
        /// the key `'01'`, which parses to the literal `1`. So only the keys of the column's own type are pushed
        /// down, and integer keys for an integer column, which the set converts exactly or not at all.
        const DataTypePtr key_type = removeLowCardinalityAndNullable(set_types.front());
        const auto is_plain_integer = [](const DataTypePtr & type) { return isInteger(type) && !isBool(type); };
        /// `Bool` and `SimpleAggregateFunction(f, Bool)` are checked apart because they `equals` `UInt8`.
        if (isSimpleAggregateFunctionOfBool(*key_type) || isBool(key_type) != isBool(column->cmp_type)
            || (!key_type->equals(*column->cmp_type) && !(is_plain_integer(key_type) && is_plain_integer(column->cmp_type))))
            return {};

        const IColumn & elements = *set_elements.front();
        String list;
        for (size_t i = 0, size = elements.size(); i < size; ++i)
        {
            const Field element = elements[i];
            /// A NULL key matches no row on either side, so it is skipped exactly.
            if (element.isNull())
                continue;
            bool is_float_zero = false;
            auto literal = makeLiteral(*column, element, set_types.front(), &is_float_zero);
            if (!literal)
                return {};
            /// BigQuery finds both zeros by the key `0`. Whether the set does depends on how it hashes its keys,
            /// so matching both keeps every row, but is not exact.
            if (is_float_zero && (negated || !allow_widening))
                return {};
            if (!list.empty())
                list += ", ";
            list += *literal;
        }
        if (list.empty())
            return {};

        /// A NULL is in no set. For a NULL row `IN` and `NOT IN` give NULL in BigQuery and in ClickHouse (for a
        /// `Nullable` column; 0 and 1 otherwise). Here `IN` is made false and `NOT IN` true for such a row, which
        /// is a definite value in place of NULL (see `convert`), and is what ClickHouse gives where it does not
        /// give NULL.
        const bool nullable = !column->field->required;
        if (negated)
        {
            if (nullable)
                return fmt::format("{0} IS NULL OR {0} NOT IN ({1})", column->identifier, list);
            return fmt::format("{} NOT IN ({})", column->identifier, list);
        }
        if (nullable)
            return fmt::format("{0} IS NOT NULL AND {0} IN ({1})", column->identifier, list);
        return fmt::format("{} IN ({})", column->identifier, list);
    }

    const BigQueryFields & fields;
    FormatSettings comparison_format_settings;
};

}

String buildBigQueryRowRestriction(const ActionsDAG & filter_actions_dag, const BigQueryFields & fields, const ContextPtr & context)
{
    const auto & outputs = filter_actions_dag.getOutputs();
    if (outputs.empty())
        return {};

    RowRestrictionBuilder builder(fields, context);
    auto restriction = builder.convert(RPNBuilderTreeNode(outputs.front(), context), /*allow_widening*/ true);
    if (!restriction || restriction->size() > MAX_ROW_RESTRICTION_LENGTH)
        return {};
    return *restriction;
}

}
