#include <base/arithmeticOverflow.h>
#include <Formats/FormatSettings.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Access/EnabledRowPolicies.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Analyzer/TableNode.h>
#include <Columns/ColumnConst.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/TimezoneMixin.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Interpreters/TreeRewriter.h>
#include <Parsers/InDepthNodeVisitor.h>
#include <Interpreters/Context.h>
#include <IO/WriteBufferFromString.h>
#include <Storages/IStorage.h>
#include <Storages/transformQueryForExternalDatabase.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/transformQueryForExternalDatabaseAnalyzer.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>
#include <queue>
#include <vector>


namespace DB
{
namespace Setting
{
    extern const SettingsBool external_table_strict_query;
    extern const SettingsBool external_storage_push_down_limit;
    extern const SettingsUInt64 parallel_replicas_count;
    extern const SettingsBool transform_null_in;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_QUERY;
    extern const int UNSUPPORTED_METHOD;
}

namespace
{

/// Everything except numbers is put as string literal.
class ReplacingConstantExpressionsMatcherNumOrStr
{
public:
    struct Data
    {
        Block block_with_constants;
        /// Leave a constant of a date and time type with an explicit time zone as an expression,
        /// so that the condition is not pushed down (see `ExternalDatabaseLiteralConverter`).
        bool keep_constants_with_time_zone = false;
    };

    static bool needChildVisit(ASTPtr &, const ASTPtr &)
    {
        return true;
    }

    static void visit(ASTPtr & node, Data & data)
    {
        const Block & block_with_constants = data.block_with_constants;

        const auto * function = node->as<ASTFunction>();
        if (!function)
            return;

        /// A constant row value or `IN` list keeps its structure, its elements are folded one by one.
        if (function->name == "tuple")
            return;

        std::string name = node->getColumnName();
        if (block_with_constants.has(name))
        {
            const auto & result = block_with_constants.getByName(name);
            if (!isColumnConst(*result.column))
                return;

            if (result.column->isNullAt(0))
            {
                node = make_intrusive<ASTLiteral>(Field());
            }
            else if (holdsEnumValue(assert_cast<const ColumnConst &>(*result.column).getDataColumnPtr(), result.type))
            {
                /// Left as is, so the condition is not pushed down: an `Enum` compares by name or by value depending on the other operand.
                return;
            }
            else if (isNumber(result.type))
            {
                node = make_intrusive<ASTLiteral>(assert_cast<const ColumnConst &>(*result.column).getField());
            }
            else
            {
                /// Everything except numbers is put as string literal. This is important for Date, DateTime, UUID.

                if (data.keep_constants_with_time_zone)
                {
                    const auto * with_time_zone = dynamic_cast<const TimezoneMixin *>(removeLowCardinalityAndNullable(result.type).get());
                    if (with_time_zone && with_time_zone->hasExplicitTimeZone())
                        return;
                }

                const IColumn & inner_column = assert_cast<const ColumnConst &>(*result.column).getDataColumn();

                WriteBufferFromOwnString out;
                result.type->getDefaultSerialization()->serializeText(inner_column, 0, out, getDefaultFormatSettings());
                node = make_intrusive<ASTLiteral>(out.str());
            }
        }
    }
};

struct ReplaceLiteralToExprVisitorData
{
    using TypeToVisit = ASTFunction;

    void visit(ASTFunction & func, ASTPtr &) const
    {
        if (func.name == "and" || func.name == "or")
        {
            for (auto & argument : func.arguments->children)
            {
                auto * literal_expr = typeid_cast<ASTLiteral *>(argument.get());
                UInt64 value = 0;
                if (literal_expr && literal_expr->value.tryGet<UInt64>(value) && (value == 0 || value == 1))
                {
                    /// 1 -> 1=1, 0 -> 1=0.
                    if (value)
                        argument = makeASTOperator("equals", make_intrusive<ASTLiteral>(1), make_intrusive<ASTLiteral>(1));
                    else
                        argument = makeASTOperator("equals", make_intrusive<ASTLiteral>(1), make_intrusive<ASTLiteral>(0));
                }
            }
        }
    }
};

using ReplaceLiteralToExprVisitor = InDepthNodeVisitor<OneTypeMatcher<ReplaceLiteralToExprVisitorData>, true>;

/// A condition that is always true or always false, as the comparison `1 = 1` or `1 = 0`: a database
/// without a boolean type accepts only a comparison where a condition is expected, and not a constant.
ASTPtr makeConstantCondition(bool value)
{
    return makeASTOperator("equals", make_intrusive<ASTLiteral>(1), make_intrusive<ASTLiteral>(value ? 1 : 0));
}

/// Whether the function is such a comparison, written by `makeConstantCondition` or by `ReplaceLiteralToExprVisitor`.
bool isConstantCondition(const ASTFunction & function)
{
    if (function.name != "equals" || !function.arguments || function.arguments->children.size() != 2)
        return false;

    const auto is_one_or_zero = [](const ASTPtr & argument, bool zero_is_allowed)
    {
        const auto * literal = argument->as<ASTLiteral>();
        if (!literal)
            return false;

        Int64 signed_value = 0;
        if (literal->value.tryGet<Int64>(signed_value))
            return signed_value == 1 || (zero_is_allowed && signed_value == 0);

        UInt64 unsigned_value = 0;
        if (literal->value.tryGet<UInt64>(unsigned_value))
            return unsigned_value == 1 || (zero_is_allowed && unsigned_value == 0);

        return false;
    };

    const auto & arguments = function.arguments->children;
    return is_one_or_zero(arguments[0], false) && is_one_or_zero(arguments[1], true);
}

class DropAliasesMatcher
{
public:
    struct Data {};
    Data data;

    static bool needChildVisit(ASTPtr &, const ASTPtr &)
    {
        return true;
    }

    static void visit(ASTPtr & node, Data)
    {
        if (!node->tryGetAlias().empty())
            node->setAlias({});
    }
};

void replaceConstantExpressions(
    ASTPtr & node, ContextPtr context, const NamesAndTypesList & all_columns, bool keep_constants_with_time_zone)
{
    auto syntax_result = TreeRewriter(context).analyze(node, all_columns);

    ReplacingConstantExpressionsMatcherNumOrStr::Data data;
    data.block_with_constants = KeyCondition::getBlockWithConstants(node, syntax_result, context);
    data.keep_constants_with_time_zone = keep_constants_with_time_zone;

    InDepthNodeVisitor<ReplacingConstantExpressionsMatcherNumOrStr, true> visitor(data);
    visitor.visit(node);
}

void dropAliases(ASTPtr & node)
{
    DropAliasesMatcher::Data data;
    InDepthNodeVisitor<DropAliasesMatcher, true> visitor(data);
    visitor.visit(node);
}


/// SQLite has no way to represent a NUL byte inside a string literal (see writeQuotedStringSQLite),
/// and a PostgreSQL string value cannot contain a NUL byte at all (see
/// writeQuotedStringPostgreSQLLossless), so a predicate whose string literal (possibly nested in
/// an IN tuple / array / map) contains NUL must not be pushed down to those databases; it is
/// evaluated by ClickHouse instead.
bool fieldHasStringWithNulByte(const Field & field)
{
    checkStackSize();

    switch (field.getType())
    {
        case Field::Types::String:
            return field.safeGet<String>().contains('\0');
        case Field::Types::Tuple:
            for (const auto & element : field.safeGet<Tuple>())
                if (fieldHasStringWithNulByte(element))
                    return true;
            return false;
        case Field::Types::Array:
            for (const auto & element : field.safeGet<Array>())
                if (fieldHasStringWithNulByte(element))
                    return true;
            return false;
        case Field::Types::Map:
            for (const auto & element : field.safeGet<Map>())
                if (fieldHasStringWithNulByte(element))
                    return true;
            return false;
        default:
            return false;
    }
}

/// Whether a string literal (possibly nested in an IN tuple / array / map) is written differently by
/// the SQL dialects: `LiteralEscapingStyle::Regular` escapes a quote as `\'` and a backslash as `\\`,
/// which is what MySQL reads back, while a standard-conforming database (PostgreSQL, SQLite) reads the
/// backslash literally and ends the string at the quote. A caller that does not know the dialect of its
/// remote (the XDBC bridge reports the identifier quoting style only) must not push such a literal down:
/// the remote would compare against different bytes and drop the matching rows before ClickHouse can
/// filter them itself.
bool fieldHasStringWithDialectSpecificEscaping(const Field & field)
{
    checkStackSize();

    switch (field.getType())
    {
        case Field::Types::String:
        {
            const auto & value = field.safeGet<String>();
            return std::any_of(value.begin(), value.end(), [](char c)
            {
                const auto byte = static_cast<unsigned char>(c);
                return c == '\'' || c == '\\' || byte < 0x20 || byte == 0x7F;
            });
        }
        case Field::Types::Tuple:
            for (const auto & element : field.safeGet<Tuple>())
                if (fieldHasStringWithDialectSpecificEscaping(element))
                    return true;
            return false;
        case Field::Types::Array:
            for (const auto & element : field.safeGet<Array>())
                if (fieldHasStringWithDialectSpecificEscaping(element))
                    return true;
            return false;
        case Field::Types::Map:
            for (const auto & element : field.safeGet<Map>())
                if (fieldHasStringWithDialectSpecificEscaping(element))
                    return true;
            return false;
        default:
            return false;
    }
}

/// SQLite parses ClickHouse's unquoted `inf` and `nan` spellings as identifiers rather than
/// numeric literals. Keep predicates containing non-finite floating-point values local.
bool fieldHasNonFiniteFloatingPointValue(const Field & field)
{
    checkStackSize();

    switch (field.getType())
    {
        case Field::Types::Float64:
            return !std::isfinite(field.safeGet<Float64>());
        case Field::Types::Tuple:
            for (const auto & element : field.safeGet<Tuple>())
                if (fieldHasNonFiniteFloatingPointValue(element))
                    return true;
            return false;
        case Field::Types::Array:
            for (const auto & element : field.safeGet<Array>())
                if (fieldHasNonFiniteFloatingPointValue(element))
                    return true;
            return false;
        case Field::Types::Map:
            for (const auto & element : field.safeGet<Map>())
                if (fieldHasNonFiniteFloatingPointValue(element))
                    return true;
            return false;
        default:
            return false;
    }
}

/// Whether a literal (possibly nested in an IN tuple) keeps its value when it is written in Transact-SQL
/// (see `FieldVisitorToStringMSSQL` in `ASTLiteral.cpp`). This is a list of what does, so that
/// a predicate with any other literal is evaluated by ClickHouse:
///  - integers of up to 64 bits and decimals of up to 38 digits: a numeric literal of SQL Server has at
///    most 38 digits, and a longer one is an error for the whole query;
///  - finite floating-point numbers: there are no literals for infinity and NaN;
///  - booleans, which are written as 1 and 0;
///  - strings without a NUL byte and without a backslash right before a line break, which SQL Server
///    takes for a continuation of the literal on the next line and removes together with the line break.
bool fieldIsRepresentableInMSSQL(const Field & field)
{
    checkStackSize();

    switch (field.getType())
    {
        case Field::Types::Null:
        case Field::Types::UInt64:
        case Field::Types::Int64:
        case Field::Types::Bool:
        case Field::Types::Decimal32:
        case Field::Types::Decimal64:
        case Field::Types::Decimal128:
            return true;
        case Field::Types::Float64:
            return std::isfinite(field.safeGet<Float64>());
        case Field::Types::String:
        {
            const auto & value = field.safeGet<String>();
            return !value.contains('\0') && !value.contains("\\\n") && !value.contains("\\\r");
        }
        case Field::Types::Tuple:
            for (const auto & element : field.safeGet<Tuple>())
                if (!fieldIsRepresentableInMSSQL(element))
                    return false;
            return true;
        default:
            return false;
    }
}

/// External databases have no ClickHouse-compatible syntax for `Array` / `Map` literals: the
/// dialect formatters (see `FieldVisitorToStringForDialect` in `ASTLiteral.cpp`) would emit them
/// with ClickHouse `[...]` syntax, which the external database rejects. A top-level `Array` is
/// rejected in `isCompatible` directly, but such values can also hide inside `IN` tuples, e.g.
/// `(id, arr_col) IN ((1, [1, 2]))`, so the check has to recurse. `Tuple` itself stays allowed:
/// it serializes as a parenthesized list, which external databases understand in `IN` sets.
bool fieldContainsArrayOrMap(const Field & field)
{
    checkStackSize();

    switch (field.getType())
    {
        case Field::Types::Array:
        case Field::Types::Map:
            return true;
        case Field::Types::Tuple:
            for (const auto & element : field.safeGet<Tuple>())
                if (fieldContainsArrayOrMap(element))
                    return true;
            return false;
        default:
            return false;
    }
}

bool fieldContainsNull(const Field & field)
{
    checkStackSize();

    if (field.isNull())
        return true;
    if (field.getType() == Field::Types::Tuple)
        for (const auto & element : field.safeGet<Tuple>())
            if (fieldContainsNull(element))
                return true;
    return false;
}

bool astContainsNullLiteral(const ASTPtr & node)
{
    checkStackSize();

    if (const auto * literal = node->as<ASTLiteral>())
        return fieldContainsNull(literal->value);
    for (const auto & child : node->children)
        if (astContainsNullLiteral(child))
            return true;
    return false;
}

/// The value of a literal or of a `tuple(...)` of literals at any depth.
std::optional<Field> tryGetLiteralTupleValue(const ASTPtr & node)
{
    checkStackSize();

    if (const auto * literal = node->as<ASTLiteral>())
        return literal->value;

    const auto * function = node->as<ASTFunction>();
    if (!function || function->name != "tuple" || !function->arguments)
        return {};

    Tuple elements;
    for (const auto & argument : function->arguments->children)
    {
        auto element = tryGetLiteralTupleValue(argument);
        if (!element)
            return {};
        elements.push_back(std::move(*element));
    }
    return Field(std::move(elements));
}

/// ClickHouse leaves the `NULL` members of an `IN` set (and the rows with a `NULL` element of a multi-column set) out of
/// the set, while the three-valued logic does not. Returns false if the set has no `NULL`-free form to push down.
bool removeNullMembersFromINSet(ASTFunction & function)
{
    auto & arguments = function.arguments->children;
    auto & rhs = arguments[1];

    std::optional<Field> function_set;
    const auto * rhs_literal = rhs->as<ASTLiteral>();
    if (!rhs_literal && !(function_set = tryGetLiteralTupleValue(rhs)))
        return !astContainsNullLiteral(rhs);
    const Field & set = rhs_literal ? rhs_literal->value : *function_set;

    if (!fieldContainsNull(set))
        return true;

    bool multi_column = false;
    const auto * lhs_function = arguments[0]->as<ASTFunction>();
    if (lhs_function && (lhs_function->name == "tuple" || lhs_function->name.empty()))
    {
        if (lhs_function->name.empty() || !lhs_function->arguments || lhs_function->arguments->children.size() < 2)
            return false;
        multi_column = true;
    }

    if (set.getType() != Field::Types::Tuple)
        return false;

    const auto & members = set.safeGet<Tuple>();
    if (multi_column && !members.empty() && members[0].getType() != Field::Types::Tuple)
        return false;

    Tuple kept;
    for (const auto & member : members)
    {
        bool skip = false;
        if (!multi_column)
            skip = member.isNull();
        else if (member.getType() == Field::Types::Tuple)
            for (const auto & element : member.safeGet<Tuple>())
                skip |= element.isNull();

        if (skip)
            continue;
        if (fieldContainsNull(member))
            return false;
        kept.push_back(member);
    }

    if (kept.empty())
        return false;

    Field new_set = kept.size() == 1 ? Field(kept.front()) : Field(std::move(kept));
    rhs = make_intrusive<ASTLiteral>(std::move(new_set));
    return true;
}

/// Position in the filter: only whether a predicate is TRUE (`Positive`) or FALSE (`Negative`, under `NOT`) matters; `Exact`: its value.
enum class Polarity
{
    Positive,
    Negative,
    Exact,
};

/// Appends the elements of the row value `node` that can be `NULL` (a nested row value contributes its own elements).
void collectNullableRowValueElements(const ASTPtr & node, const NamesAndTypesList & columns, ASTs & result)
{
    checkStackSize();

    if (const auto * function = node->as<ASTFunction>();
        function && (function->name == "tuple" || function->name.empty()) && function->arguments)
    {
        for (const auto & element : function->arguments->children)
            collectNullableRowValueElements(element, columns, result);
        return;
    }

    if (const auto * literal = node->as<ASTLiteral>())
    {
        if (fieldContainsNull(literal->value))
            result.push_back(make_intrusive<ASTLiteral>(Field()));
        return;
    }

    if (const auto * identifier = node->as<ASTIdentifier>())
        if (auto column = columns.tryGetByName(identifier->name()); column && !isNullableOrLowCardinalityNullable(column->type))
            return;

    result.push_back(node->clone());
}

/// ClickHouse's `in` / `notIn` of a row value with a `NULL` element is false / true, SQL's is UNKNOWN: test such elements.
void addNullTestsToRowValueIN(ASTPtr & node, Polarity polarity, const NamesAndTypesList & columns)
{
    checkStackSize();

    auto * function = node->as<ASTFunction>();
    if (!function || !function->arguments)
        return;

    const String name = function->name;
    Polarity arguments_polarity = Polarity::Exact;
    if (name == "and" || name == "or")
        arguments_polarity = polarity;
    else if (name == "not" && polarity != Polarity::Exact)
        arguments_polarity = polarity == Polarity::Positive ? Polarity::Negative : Polarity::Positive;
    for (auto & argument : function->arguments->children)
        addNullTestsToRowValueIN(argument, arguments_polarity, columns);

    const bool is_in = name == "in";
    if (!((is_in && polarity != Polarity::Positive) || (name == "notIn" && polarity != Polarity::Negative)))
        return;

    const auto & lhs = function->arguments->children.at(0);
    const auto * lhs_function = lhs->as<ASTFunction>();
    if (!lhs_function || !(lhs_function->name == "tuple" || lhs_function->name.empty()))
        return;

    ASTs elements;
    collectNullableRowValueElements(lhs, columns, elements);
    if (elements.empty())
        return;

    auto tests = makeASTOperator(is_in ? "and" : "or");
    for (auto & element : elements)
        tests->arguments->children.push_back(makeASTOperator(is_in ? "isNotNull" : "isNull", std::move(element)));
    tests->arguments->children.push_back(node);
    node = std::move(tests);
}

/// Returns true if the field can only be written back in ClickHouse-specific syntax that an
/// external database cannot parse: an `Array` / `Map` at any depth, or a tuple with fewer than
/// two elements (which has no plain parenthesized form and can only be written as `tuple(...)`).
/// Mirrors what `FieldVisitorToStringForDialect` rejects at format time for the PostgreSQL /
/// SQLite escaping styles, for use where the `Regular` or the `MySQL` style is formatted instead.
bool fieldRequiresClickHouseOnlySyntax(const Field & field)
{
    checkStackSize();

    switch (field.getType())
    {
        case Field::Types::Array:
        case Field::Types::Map:
            return true;
        case Field::Types::Tuple:
        {
            const auto & tuple = field.safeGet<Tuple>();
            if (tuple.size() < 2)
                return true;
            for (const auto & element : tuple)
                if (fieldRequiresClickHouseOnlySyntax(element))
                    return true;
            return false;
        }
        default:
            return false;
    }
}

/// Returns true if `node` references a column of UUID type, including when that reference
/// is nested inside a tuple or another expression (e.g. the row comparison
/// `(uuid_col, x) < (...)`). ClickHouse and external databases (e.g. PostgreSQL) sort UUIDs
/// differently, so range comparisons involving a UUID column cannot be pushed down without
/// silently dropping rows.
bool containsUUIDColumn(const ASTPtr & node, const NamesAndTypesList & available_columns)
{
    /// The depth of the AST is user-controlled: fail with TOO_DEEP_RECURSION instead of exhausting the stack.
    checkStackSize();

    if (const auto * identifier = node->as<ASTIdentifier>())
    {
        for (const auto & column : available_columns)
            if (column.name == identifier->name())
                /// Unwrap LowCardinality / Nullable so e.g. LowCardinality(UUID) is recognised too.
                return WhichDataType(removeLowCardinalityAndNullable(column.type)).isUUID();
        return false;
    }

    for (const auto & child : node->children)
        if (containsUUIDColumn(child, available_columns))
            return true;

    return false;
}

/// The type of the column, if `node` is one of the columns.
DataTypePtr getTypeIfColumn(const ASTPtr & node, const NamesAndTypesList & available_columns)
{
    const auto * identifier = node->as<ASTIdentifier>();
    if (!identifier)
        return nullptr;

    for (const auto & column : available_columns)
        if (column.name == identifier->name())
            return column.type;
    return nullptr;
}

/// Whether the values of the type are `UInt8`, which includes `Bool`, possibly `Nullable` or `LowCardinality`.
bool hasUInt8Values(const DataTypePtr & type)
{
    return WhichDataType(removeLowCardinalityAndNullable(type)).isUInt8();
}

/// The type of the column, if `node` is a column whose type is `UInt8`, which includes `Bool`.
DataTypePtr getTypeIfUInt8Column(const ASTPtr & node, const NamesAndTypesList & available_columns)
{
    const DataTypePtr type = getTypeIfColumn(node, available_columns);
    return type && hasUInt8Values(type) ? type : nullptr;
}

/// Whether the field is the number 0, or `std::nullopt` if it is not an integer number.
std::optional<bool> isZero(const Field & field)
{
    if (field.getType() == Field::Types::UInt64)
        return field.safeGet<UInt64>() == 0;
    if (field.getType() == Field::Types::Int64)
        return field.safeGet<Int64>() == 0;
    return std::nullopt;
}

/// Replaces the number 0 or 1 with the string '0' or '1'. See `quoteZeroAndOneComparedWithUInt8Column`.
/// The number is signed if it comes from a constant expression or a query parameter of a signed type,
/// such as `toInt64(1)`. A `Bool` literal is left alone: it is written as `true` or `false`.
bool quoteZeroOrOne(Field & field)
{
    bool value = false;
    if (field.getType() == Field::Types::UInt64 && field.safeGet<UInt64>() <= 1)
        value = field.safeGet<UInt64>() == 1;
    else if (field.getType() == Field::Types::Int64 && (field.safeGet<Int64>() == 0 || field.safeGet<Int64>() == 1))
        value = field.safeGet<Int64>() == 1;
    else
        return false;

    field = String(value ? "1" : "0");
    return true;
}

bool quoteZeroOrOne(ASTPtr & node)
{
    const auto * literal = node->as<ASTLiteral>();
    if (!literal)
        return false;

    Field value = literal->value;
    if (!quoteZeroOrOne(value))
        return false;

    node = make_intrusive<ASTLiteral>(std::move(value));
    return true;
}

/// The elements of a list, which is one literal `(0, 1)` or `(1)`, or `tuple(0, 1)`, or a function with an empty
/// name around the elements, see `isCompatible`. `std::nullopt` if an element is not a literal.
std::optional<Tuple> getLiteralsOfList(const ASTPtr & node)
{
    if (const auto * literal = node->as<ASTLiteral>())
    {
        if (literal->value.getType() == Field::Types::Tuple)
            return literal->value.safeGet<Tuple>();
        return Tuple{literal->value};
    }

    const auto * function = node->as<ASTFunction>();
    if (!function || !(function->name.empty() || function->name == "tuple") || !function->arguments)
        return std::nullopt;

    Tuple elements;
    for (const auto & element : function->arguments->children)
    {
        const auto * literal = element->as<ASTLiteral>();
        if (!literal)
            return std::nullopt;
        elements.push_back(literal->value);
    }
    return elements;
}

/// The same for the list of an `IN`. Nothing is changed, and false is returned, if the rewritten list could
/// select other rows than ClickHouse does:
/// - if an element is not a literal, or is a `NULL`;
/// - if `zero_membership_is_needed` (the column is not `Nullable`, see `keepRowsWithNullReadAsZero`) and an
///   element is not an integer: ClickHouse converts it to the type of the column, so a string such as '0'
///   is the number 0 as well, and whether 0 is in the list is not known here.
/// Otherwise `contains_zero` is set to whether the number 0 is in the list.
bool quoteZeroOrOneInList(ASTPtr & node, bool zero_membership_is_needed, bool & contains_zero)
{
    const std::optional<Tuple> literals = getLiteralsOfList(node);
    if (!literals)
        return false;

    contains_zero = false;
    for (const auto & element : *literals)
    {
        if (element.isNull())
            return false;

        const std::optional<bool> is_zero = isZero(element);
        if (!is_zero && zero_membership_is_needed)
            return false;
        contains_zero |= is_zero.value_or(false);
    }

    bool changed = false;
    if (const auto * literal = node->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::Tuple)
    {
        Tuple elements = literal->value.safeGet<Tuple>();
        for (auto & element : elements)
            changed |= quoteZeroOrOne(element);
        if (changed)
            node = make_intrusive<ASTLiteral>(Field(std::move(elements)));
    }
    else if (auto * function = node->as<ASTFunction>())
    {
        for (auto & element : function->arguments->children)
            changed |= quoteZeroOrOne(element);
    }
    else
        changed = quoteZeroOrOne(node);

    return changed;
}

/// The same for a multi-column `IN`, `(a, b) IN ((0, 1), (1, 2))`: 0 and 1 are quoted at the positions of the
/// `UInt8` columns of the left side, in every row of the set. The set is a literal with a tuple for each row,
/// or a `tuple` of rows, and a single row is wrapped in a function with an empty name, see
/// `wrapSingleRowTupleSetForINNode`.
///
/// It is rewritten only if it then selects the rows that ClickHouse selects, and is left as it is otherwise:
/// for a `boolean` column PostgreSQL still rejects it, which is better than rows that are silently missing.
/// - Every element of the left side has to be a `Nullable` column, whatever its type. A column that is not
///   `Nullable` reads a `NULL` of PostgreSQL as a default value, see `keepRowsWithNullReadAsZero`, and a row
///   with it can be selected by a tuple with this value, which no simple addition to the `IN` expresses.
/// - Every row of the set has to be a tuple of literals of the size of the left side, without a `NULL`.
/// - It must not be a `NOT IN`, or an `IN` under a `NOT`, which the caller checks: for a row whose tuple has
///   a `NULL`, the `IN` is false in ClickHouse and unknown in PostgreSQL, so its negation selects the row
///   only in ClickHouse.
void quoteZeroOrOneInRows(const ASTPtr & left, ASTPtr & right, const NamesAndTypesList & available_columns)
{
    const auto * left_tuple = left->as<ASTFunction>();
    if (!left_tuple || left_tuple->name != "tuple" || !left_tuple->arguments)
        return;

    std::vector<bool> positions;
    for (const auto & element : left_tuple->arguments->children)
    {
        const DataTypePtr type = getTypeIfColumn(element, available_columns);
        if (!type || !removeLowCardinality(type)->isNullable())
            return;
        positions.push_back(hasUInt8Values(type));
    }
    if (std::ranges::find(positions, true) == positions.end())
        return;

    const auto can_be_rewritten = [&](const std::optional<Tuple> & row)
    {
        return row && row->size() == positions.size()
            && std::ranges::none_of(*row, [](const Field & element) { return element.isNull(); });
    };

    const auto quote_row_field = [&](Field & row)
    {
        Tuple elements = row.safeGet<Tuple>();
        bool changed = false;
        for (size_t i = 0; i < elements.size(); ++i)
            if (positions[i])
                changed |= quoteZeroOrOne(elements[i]);
        if (changed)
            row = std::move(elements);
        return changed;
    };

    const auto quote_row = [&](ASTPtr & row)
    {
        if (const auto * literal = row->as<ASTLiteral>())
        {
            Field value = literal->value;
            if (quote_row_field(value))
                row = make_intrusive<ASTLiteral>(std::move(value));
        }
        else if (auto * function = row->as<ASTFunction>())
        {
            for (size_t i = 0; i < positions.size(); ++i)
                if (positions[i])
                    quoteZeroOrOne(function->arguments->children[i]);
        }
    };

    /// A row is a literal with a tuple, or a `tuple` of literals.
    const auto literals_of_row = [](const ASTPtr & row) -> std::optional<Tuple>
    {
        const auto * literal = row->as<ASTLiteral>();
        if (literal && literal->value.getType() != Field::Types::Tuple)
            return std::nullopt;
        const auto * function = row->as<ASTFunction>();
        if (function && function->name != "tuple")
            return std::nullopt;
        return getLiteralsOfList(row);
    };

    if (auto * wrapper = right->as<ASTFunction>();
        wrapper && wrapper->name.empty() && wrapper->arguments && wrapper->arguments->children.size() == 1)
    {
        ASTPtr & row = wrapper->arguments->children[0];
        if (can_be_rewritten(literals_of_row(row)))
            quote_row(row);
    }
    else if (const auto * literal = right->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::Tuple)
    {
        Tuple rows = literal->value.safeGet<Tuple>();
        for (const auto & row : rows)
            if (row.getType() != Field::Types::Tuple || !can_be_rewritten(row.safeGet<Tuple>()))
                return;

        bool changed = false;
        for (auto & row : rows)
            changed |= quote_row_field(row);
        if (changed)
            right = make_intrusive<ASTLiteral>(Field(std::move(rows)));
    }
    else if (auto * rows = right->as<ASTFunction>(); rows && rows->name == "tuple" && rows->arguments)
    {
        for (const auto & row : rows->arguments->children)
            if (!can_be_rewritten(literals_of_row(row)))
                return;

        for (auto & row : rows->arguments->children)
            quote_row(row);
    }
}

/// How the result of an expression decides whether a row is selected: the row is selected if the expression
/// is true (the filter itself and the operands of `AND` and `OR`), if it is false (under a `NOT`), or in a
/// way that is not followed here (an argument of another function).
enum class FilterPolarity : uint8_t
{
    Positive,
    Negative,
    Unknown,
};

/// A column that is not `Nullable` reads a `NULL` of PostgreSQL as 0, so the filter that ClickHouse applies
/// sees 0 in such a row, while for PostgreSQL the comparison with the `NULL` is neither true nor false and
/// the row is not selected. If the comparison `node` of `column` was rewritten, it must not lose the rows
/// that the filter selects after this conversion. `true_for_zero` is the result of the comparison for 0:
/// - if it is true, the rows with `NULL` are added, unless the row is selected when the comparison is false;
/// - if it is false, the comparison is made false, not unknown, for the rows with `NULL`, unless the row is
///   selected when the comparison is true: then it is not selected either way.
/// An index on the column can still be used, unlike with a `coalesce` around it.
void keepRowsWithNullReadAsZero(ASTPtr & node, const ASTPtr & column, bool true_for_zero, FilterPolarity polarity)
{
    if (true_for_zero && polarity != FilterPolarity::Negative)
        node = makeASTOperator("or", node, makeASTOperator("isNull", column->clone()));
    else if (!true_for_zero && polarity != FilterPolarity::Positive)
        node = makeASTOperator("and", node, makeASTOperator("isNotNull", column->clone()));
}

/// A `boolean` column of PostgreSQL is read as `UInt8`, so a query compares it with a number:
/// `WHERE deleted = 0`. PostgreSQL has no comparison of a `boolean` with an integer and rejects the
/// filter (`operator does not exist: boolean = integer`). Whether a `UInt8` column is a `boolean` or a
/// number there is not known here: a table can declare it either way. A quoted literal is right for
/// both: PostgreSQL gives a literal of an unknown type the type of the column it is compared with, and
/// reads '0' and '1' as `false` and `true` for a `boolean` and as numbers for a numeric column, and it
/// still uses an index on the column. So in the equality comparisons and `IN` of a `UInt8` column the
/// numbers 0 and 1 are written quoted. Other numbers have no reading as a `boolean` and are left as
/// they are.
///
/// Before this, such a filter over a `boolean` column failed, so a comparison that is rewritten here must
/// select exactly the rows that ClickHouse selects from the values it reads, see `keepRowsWithNullReadAsZero`.
void quoteZeroAndOneComparedWithUInt8Column(
    ASTPtr & node, const NamesAndTypesList & available_columns, bool transform_null_in, FilterPolarity polarity)
{
    /// The depth of the AST is user-controlled: fail with TOO_DEEP_RECURSION instead of exhausting the stack.
    checkStackSize();

    auto * function = node->as<ASTFunction>();
    if (!function || !function->arguments)
        return;

    auto & arguments = function->arguments->children;
    const String & name = function->name;

    if (arguments.size() == 2 && (name == "equals" || name == "notEquals"))
    {
        for (const size_t column_index : {0, 1})
        {
            const size_t literal_index = 1 - column_index;
            const DataTypePtr type = getTypeIfUInt8Column(arguments[column_index], available_columns);
            const auto * literal = arguments[literal_index]->as<ASTLiteral>();
            if (!type || !literal)
                continue;

            const std::optional<bool> is_zero = isZero(literal->value);
            if (quoteZeroOrOne(arguments[literal_index]) && is_zero && !removeLowCardinality(type)->isNullable())
            {
                const ASTPtr column = arguments[column_index];
                const bool true_for_zero = (name == "equals") == *is_zero;
                keepRowsWithNullReadAsZero(node, column, true_for_zero, polarity);
            }
            return;
        }
    }
    else if (arguments.size() == 2 && (name == "in" || name == "notIn"))
    {
        /// With `transform_null_in` a `NULL` is a value like any other for `IN`: a row with it is selected by
        /// `NOT IN`, which PostgreSQL does not do, so the `IN` is left as it is.
        if (transform_null_in)
            return;

        if (const DataTypePtr type = getTypeIfUInt8Column(arguments[0], available_columns))
        {
            const bool is_nullable = removeLowCardinality(type)->isNullable();
            bool contains_zero = false;
            if (quoteZeroOrOneInList(arguments[1], /*zero_membership_is_needed=*/ !is_nullable, contains_zero) && !is_nullable)
            {
                const ASTPtr column = arguments[0];
                const bool true_for_zero = (name == "in") == contains_zero;
                keepRowsWithNullReadAsZero(node, column, true_for_zero, polarity);
            }
        }
        else if (name == "in" && polarity == FilterPolarity::Positive)
            quoteZeroOrOneInRows(arguments[0], arguments[1], available_columns);
        return;
    }

    FilterPolarity polarity_of_arguments = FilterPolarity::Unknown;
    if (name == "and" || name == "or")
        polarity_of_arguments = polarity;
    else if (name == "not" && polarity == FilterPolarity::Positive)
        polarity_of_arguments = FilterPolarity::Negative;
    else if (name == "not" && polarity == FilterPolarity::Negative)
        polarity_of_arguments = FilterPolarity::Positive;

    for (auto & argument : arguments)
        quoteZeroAndOneComparedWithUInt8Column(argument, available_columns, transform_null_in, polarity_of_arguments);
}

/// Returns true if the AST node is a tuple: either an `ASTLiteral` holding a `Tuple` field
/// (the parser's fast-path literal conversion) or an explicit `tuple(...)` function call.
bool isTupleNode(const ASTPtr & node)
{
    if (const auto * literal = node->as<ASTLiteral>())
        return literal->value.getType() == Field::Types::Tuple;
    if (const auto * function = node->as<ASTFunction>())
        return function->name == "tuple";
    return false;
}

/// A single-row multi-column IN set (e.g. `(id, name) IN ((1, 'a'))`) must keep its outer
/// parentheses when re-serialized for the external database: without them the IN clause becomes
/// `IN (1, 'a')` — which external databases misinterpret as two separate scalar values instead of
/// one tuple. Such a set arrives in one of two carriers, and we wrap either of them in a function
/// with empty name so it formats with an extra pair of parentheses, `((1, 'a'))`:
/// - the parser's fast-path literal conversion, `in(tuple(id, name), ASTLiteral(Tuple{1, 'a'}))`,
///   whose `ASTLiteral(Tuple)` formats as `(1, 'a')`;
/// - an explicit function call, `(id, name) IN (tuple(1, 'a'))`, whose `tuple` is later switched
///   to the operator form and also formats as `(1, 'a')`.
///
/// We only do this when:
/// 1. The LHS of IN is a multi-column tuple (`ASTFunction("tuple")`). For scalar IN like
///    `id IN (1, 2)`, the `ASTLiteral(Tuple{1, 2})` is a flat list of values and must NOT be wrapped.
/// 2. The tuple represents a single row (its elements are plain values, not nested tuples).
///    For multi-row sets like `(id, name) IN ((1, 'a'), (2, 'b'))` the set is a tuple of tuples
///    which already formats with the correct nested parentheses.
void wrapSingleRowTupleSetForINNode(ASTFunction & function)
{
    if (!(function.name == "in" || function.name == "notIn")
        || !function.arguments || function.arguments->children.size() != 2)
        return;

    const auto * lhs_func = function.arguments->children[0]->as<ASTFunction>();
    if (!lhs_func || lhs_func->name != "tuple")
        return;

    auto & rhs = function.arguments->children[1];

    if (const auto * rhs_literal = rhs->as<ASTLiteral>())
    {
        if (rhs_literal->value.getType() != Field::Types::Tuple)
            return;

        const auto & tup = rhs_literal->value.safeGet<Tuple>();
        if (!tup.empty() && tup[0].getType() != Field::Types::Tuple)
            rhs = makeASTFunction("", rhs);
        return;
    }

    if (const auto * rhs_func = rhs->as<ASTFunction>();
        rhs_func && rhs_func->name == "tuple" && rhs_func->arguments)
    {
        /// The user's own parentheses around the RHS (`IN (tuple(...))`) set the `parenthesized`
        /// flag on the `tuple` node; together with the parentheses of the operator form of `tuple`
        /// (or of the wrapper added below) they would produce a redundant layer, `IN (((1, 'a')))`.
        rhs->setParenthesized(false);

        const auto & elements = rhs_func->arguments->children;
        if (!elements.empty() && !isTupleNode(elements[0]))
            rhs = makeASTFunction("", rhs);
    }
}

/// Where a tuple may legally appear as the row value `(a, b)` in the SQL of the external
/// database. SQLite and MySQL accept row values only next to a comparison or `IN`
/// (`(a, b) = (1, 'x')`, `(a, b) IN ((1, 'x'), (2, 'y'))`); anywhere else - e.g. in the SELECT
/// list or as the argument of `IS NOT NULL` - the parenthesized form is a syntax error there
/// (SQLite reports "row value misused"), so such tuples must be rejected in ClickHouse instead
/// of being sent as broken SQL.
enum class RowValueContext
{
    /// A tuple here has no valid text form for the external database.
    Disallowed,
    /// A boolean position: the whole pushed-down `WHERE`, or an operand of `AND` / `OR` / `NOT`.
    /// No external database accepts a row value as a condition (PostgreSQL: "argument of WHERE
    /// must be type boolean, not type record"), not even the ones that accept row values as
    /// ordinary value expressions.
    BooleanPredicate,
    /// A tuple here is a row value: an operand of a comparison, the left-hand side of `IN`,
    /// or an element of an `IN` set.
    RowValue,
    /// The node is the right-hand side of `IN`: a tuple here is the `IN` set itself, and its
    /// elements may in turn be row values (the multi-row case).
    INSet,
};

/// In PostgreSQL a row constructor is an ordinary value expression, valid in any expression
/// position (`SELECT (a, b)`, `WHERE (a, b) IS NOT NULL`), so the row-value position
/// restriction above does not apply to it.
bool rowValueIsValidAnywhere(LiteralEscapingStyle literal_escaping_style)
{
    return literal_escaping_style == LiteralEscapingStyle::PostgreSQL;
}

/// Whether the external database accepts the row value `(a, b)` in the position described by
/// `row_value_context`. A tuple in a `BooleanPredicate` position is never a row value for the
/// external database: it is ClickHouse's list-of-predicates form, which the callers lower to a
/// conjunction instead (the pushdown path splits it into separate predicates after this check
/// fails, `normalizeSubqueryForExternalDatabaseImpl` rewrites the `tuple` call to `and` before
/// reaching it); the folded `Tuple` literal carrier of constants stays rejected.
bool rowValueIsAllowedHere(RowValueContext row_value_context, LiteralEscapingStyle literal_escaping_style)
{
    switch (row_value_context)
    {
        case RowValueContext::RowValue:
            /// Transact-SQL has no row values at all: neither `(a, b) = (1, 2)` nor `(a, b) IN ((1, 2))`.
            return literal_escaping_style != LiteralEscapingStyle::MSSQL;
        case RowValueContext::INSet:
            return true;
        case RowValueContext::BooleanPredicate:
            return false;
        case RowValueContext::Disallowed:
            return rowValueIsValidAnywhere(literal_escaping_style);
    }
}

/// The position of an argument of `function` (the `index`-th one) with respect to row values:
/// the operands of a comparison and both sides of `IN` are the only places where the external
/// database accepts one. The elements of a row are plain values, while the elements of an `IN`
/// set are rows themselves (the multi-row case).
RowValueContext argumentRowValueContext(const String & function_name, size_t index, RowValueContext function_context)
{
    if (function_name == "and" || function_name == "or" || function_name == "not")
        return RowValueContext::BooleanPredicate;

    if (function_name == "in" || function_name == "notIn")
        return index == 0 ? RowValueContext::RowValue : RowValueContext::INSet;

    if (function_name == "equals" || function_name == "notEquals"
        || function_name == "less" || function_name == "greater"
        || function_name == "lessOrEquals" || function_name == "greaterOrEquals"
        || function_name == "isNotDistinctFrom")
        return RowValueContext::RowValue;

    if (function_name == "tuple")
        return function_context == RowValueContext::INSet ? RowValueContext::RowValue : RowValueContext::Disallowed;

    return RowValueContext::Disallowed;
}

/// Passes the constants of a comparison of a column with a constant through the converter of the caller
/// (see `ExternalDatabaseLiteralConverter`). Returns false if the comparison is not of this form,
/// or if the converter does not accept one of the constants.
bool convertLiteralsOfComparison(
    ASTFunction & function,
    const NamesAndTypesList & available_columns,
    bool negated,
    const ExternalDatabaseLiteralConverter & literal_converter)
{
    auto & arguments = function.arguments->children;
    if (arguments.size() != 2)
        return false;

    const bool is_in = function.name == "in" || function.name == "notIn";

    /// The constant is on the right of `IN`, and on either side of the other comparisons.
    size_t column_position = 0;
    if (!arguments[0]->as<ASTIdentifier>())
    {
        if (is_in || !arguments[1]->as<ASTIdentifier>())
            return false;
        column_position = 1;
    }

    const auto & column_name = arguments[column_position]->as<ASTIdentifier &>().name();
    const NameAndTypePair * column = nullptr;
    for (const auto & available_column : available_columns)
    {
        if (available_column.name == column_name)
        {
            column = &available_column;
            break;
        }
    }
    if (!column)
        return false;

    /// The converter gets the comparison as it reads with the column on the left.
    String comparison = function.name;
    if (column_position == 1)
    {
        if (comparison == "less")
            comparison = "greater";
        else if (comparison == "greater")
            comparison = "less";
        else if (comparison == "lessOrEquals")
            comparison = "greaterOrEquals";
        else if (comparison == "greaterOrEquals")
            comparison = "lessOrEquals";
    }

    auto convert = [&](Field & value)
    {
        auto converted = literal_converter(comparison, negated, *column, value);
        if (!converted)
            return false;
        value = std::move(*converted);
        return true;
    };

    auto & constant = arguments[1 - column_position];

    if (auto * literal = constant->as<ASTLiteral>())
    {
        if (is_in && literal->value.getType() == Field::Types::Tuple)
        {
            Tuple elements = literal->value.safeGet<Tuple>();
            for (auto & element : elements)
                if (!convert(element))
                    return false;
            literal->value = std::move(elements);
            return true;
        }
        return convert(literal->value);
    }

    /// A set whose elements were replaced with their values one by one.
    if (const auto * set = constant->as<ASTFunction>(); is_in && set && set->name == "tuple" && set->arguments)
    {
        for (auto & element : set->arguments->children)
        {
            auto * literal = element->as<ASTLiteral>();
            if (!literal || !convert(literal->value))
                return false;
        }
        return true;
    }

    return false;
}

bool isCompatible(
    ASTPtr & node,
    LiteralEscapingStyle literal_escaping_style,
    const NamesAndTypesList & available_columns,
    RowValueContext row_value_context,
    const NameSet & unsupported_functions,
    bool require_dialect_neutral_literals,
    const ExternalDatabaseLiteralConverter & literal_converter,
    bool negated = false)
{
    /// The AST comes from a user query, so its depth is unbounded - fail with `TOO_DEEP_RECURSION`
    /// instead of exhausting the stack.
    checkStackSize();

    if (auto * function = node->as<ASTFunction>())
    {
        if (function->parameters)   /// Parametric aggregate functions
            return false;

        if (!function->arguments)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "function->arguments is not set");

        String name = function->name;

        if (unsupported_functions.contains(name))
            return false;

        if (!(name == "and"
            || name == "or"
            || name == "not"
            || name == "equals"
            || name == "notEquals"
            || name == "less"
            || name == "greater"
            || name == "lessOrEquals"
            || name == "greaterOrEquals"
            || name == "like"
            || name == "notLike"
            || name == "in"
            || name == "notIn"
            || name == "isNull"
            || name == "isNotNull"
            || name == "tuple"))
            return false;

        /// Transact-SQL has no boolean type: a comparison or a logical operator is a condition and not a value,
        /// so it can stand only where a condition is expected, and a row of values cannot stand there.
        if (literal_escaping_style == LiteralEscapingStyle::MSSQL
            && (name != "tuple") != (row_value_context == RowValueContext::BooleanPredicate))
            return false;

        /// Range comparisons involving UUID columns must not be pushed down. ClickHouse and
        /// the external database sort UUIDs differently, so the pushed-down predicate compares
        /// against a different ordering and silently drops rows. This also covers tuple/row
        /// comparisons such as `(uuid_col, x) < (...)`, where the UUID column is nested inside
        /// a tuple. Equality and IN are order independent and remain compatible. Such predicates
        /// are applied locally instead. See https://github.com/ClickHouse/ClickHouse/issues/105558.
        if (name == "less" || name == "greater" || name == "lessOrEquals" || name == "greaterOrEquals")
        {
            for (const auto & argument : function->arguments->children)
                if (containsUUIDColumn(argument, available_columns))
                    return false;
        }

        /// A tuple with zero or one elements is represented by a function tuple(x) and is not compatible,
        /// but a normal tuple with more than one element is represented as a parenthesized expression (x, y) and is perfectly compatible.
        /// So to support tuple with zero or one elements we can clear function name to get (x) instead of tuple(x)
        if (name == "tuple")
        {
            if (function->arguments->children.size() <= 1)
            {
                function->name.clear();
            }
            /// A multi-column tuple is written as the row value `(a, b)`, which most external
            /// databases accept only next to a comparison or `IN` (see `RowValueContext`).
            /// Elsewhere - e.g. `WHERE (a, b) IS NOT NULL` - the predicate has no valid form for
            /// the external database, so it must not be pushed down and is applied locally.
            else if (!rowValueIsAllowedHere(row_value_context, literal_escaping_style))
                return false;
        }

        /// If the right hand side of IN is a table identifier (example: x IN table), then it's not compatible.
        if ((name == "in" || name == "notIn")
            && (function->arguments->children.size() != 2 || function->arguments->children[1]->as<ASTTableIdentifier>()))
            return false;

        if ((name == "in" || name == "notIn") && !removeNullMembersFromINSet(*function))
            return false;

        const bool is_comparison = name == "equals" || name == "notEquals"
            || name == "less" || name == "greater" || name == "lessOrEquals" || name == "greaterOrEquals"
            || name == "in" || name == "notIn";

        /// The converter is asked about the comparisons of a column, and `1 = 1` has no column.
        if (literal_converter && is_comparison && !isConstantCondition(*function)
            && !convertLiteralsOfComparison(*function, available_columns, negated, literal_converter))
            return false;

        if (name == "isNull" || name == "isNotNull")
        {
            /// Transact-SQL has no value for the result of a comparison, so `IS NULL` is only about a column there.
            /// A caller with a converter decides about the column too: it may read a `NULL` as another value.
            if (literal_converter || literal_escaping_style == LiteralEscapingStyle::MSSQL)
            {
                const auto & is_null_arguments = function->arguments->children;
                const auto * identifier = is_null_arguments.size() == 1 ? is_null_arguments[0]->as<ASTIdentifier>() : nullptr;
                if (!identifier)
                    return false;

                if (literal_converter)
                {
                    const auto column = std::ranges::find(available_columns, identifier->name(), &NameAndTypePair::name);
                    if (column == available_columns.end() || !literal_converter(name, negated, *column, Field()))
                        return false;
                }
            }
        }

        const bool arguments_negated = name == "not" ? !negated : negated;

        auto & arguments = function->arguments->children;
        for (size_t i = 0; i < arguments.size(); ++i)
            if (!isCompatible(arguments[i], literal_escaping_style, available_columns,
                              argumentRowValueContext(name, i, row_value_context), unsupported_functions,
                              require_dialect_neutral_literals, literal_converter, arguments_negated))
                return false;

        /// Normalize a single-row multi-column IN set so it does not collapse to scalars when
        /// re-serialized for the external database (see `wrapSingleRowTupleSetForINNode`).
        wrapSingleRowTupleSetForINNode(*function);

        /// It should be formatted in the operator form.
        function->setIsOperator(true);

        return true;
    }

    if (const auto * literal = node->as<ASTLiteral>())
    {
        /// Transact-SQL has no boolean type, so a constant cannot stand for a condition there. A constant
        /// that is true or false is written as a comparison, and a condition with another constant,
        /// like `NULL` or 2, is not sent.
        if (literal_escaping_style == LiteralEscapingStyle::MSSQL && row_value_context == RowValueContext::BooleanPredicate)
        {
            bool value = false;
            UInt64 number = 0;
            if (literal->value.getType() == Field::Types::Bool)
                value = literal->value.safeGet<bool>();
            else if (literal->value.tryGet<UInt64>(number) && number <= 1)
                value = number == 1;
            else
                return false;

            node = makeConstantCondition(value);
            return true;
        }

        /// SQLite cannot represent NUL bytes in string literals, and PostgreSQL cannot store NUL
        /// bytes in string values, so do not push such predicates down. MySQL reads `\0` back as a NUL byte.
        if ((literal_escaping_style == LiteralEscapingStyle::PostgreSQL || literal_escaping_style == LiteralEscapingStyle::SQLite)
            && fieldHasStringWithNulByte(literal->value))
            return false;

        /// The caller does not know which dialect reads the literal back (see
        /// `fieldHasStringWithDialectSpecificEscaping`), so only a string that every dialect reads the
        /// same way may be pushed down.
        if (require_dialect_neutral_literals && fieldHasStringWithDialectSpecificEscaping(literal->value))
            return false;

        if (literal_escaping_style == LiteralEscapingStyle::SQLite && fieldHasNonFiniteFloatingPointValue(literal->value))
            return false;

        if (literal_escaping_style == LiteralEscapingStyle::MSSQL && !fieldIsRepresentableInMSSQL(literal->value))
            return false;

        /// Foreign databases often have no support for Array / Map, and ClickHouse would serialize
        /// such literals with its own `[...]` syntax anyway (see `fieldContainsArrayOrMap`); this
        /// also covers Array / Map nested inside IN tuples (including single-element tuples, which
        /// are unwrapped below). Tuple literals themselves are passed to support the IN clause.
        if (fieldContainsArrayOrMap(literal->value))
            return false;

        if (literal->value.getType() == Field::Types::Tuple)
        {
            /// Represent a tuple with zero or one elements as (x) instead of tuple(x).
            auto tuple_value = literal->value.safeGet<Tuple>();
            if (tuple_value.size() == 1)
            {
                node = makeASTFunction("", make_intrusive<ASTLiteral>(tuple_value[0]));
                return true;
            }
            /// The parser folds `(1, 'x')` into a single `ASTLiteral` holding a `Tuple` field,
            /// which formats as the row value `(1, 'x')` and is therefore subject to the same
            /// position restriction as the `tuple` function above.
            if (!rowValueIsAllowedHere(row_value_context, literal_escaping_style))
                return false;
        }
        return true;
    }

    if (node->as<ASTIdentifier>())
    {
        /// Transact-SQL has no boolean type, so a column cannot stand for a condition there.
        return !(literal_escaping_style == LiteralEscapingStyle::MSSQL && row_value_context == RowValueContext::BooleanPredicate);
    }

    return false;
}

struct RemoveUnknownSubexpressionsResult
{
    bool keep;
    bool modified;
};

using SourceColumnNames = std::unordered_map<String, String>;

RemoveUnknownSubexpressionsResult removeUnknownSubexpressions(ASTPtr & node, const SourceColumnNames & known_names);

bool removeUnknownChildren(ASTs & children, const SourceColumnNames & known_names)
{

    ASTs new_children;
    bool modified = false;
    for (auto & child : children)
    {
        auto result = removeUnknownSubexpressions(child, known_names);
        modified |= result.modified;
        if (result.keep)
            new_children.push_back(child);
    }
    children = std::move(new_children);
    return modified;
}

/// return `true` if we should leave node in tree
RemoveUnknownSubexpressionsResult removeUnknownSubexpressions(ASTPtr & node, const SourceColumnNames & known_names)
{
    if (auto * ident = node->as<ASTIdentifier>())
    {
        auto it = known_names.find(ident->name());
        if (it == known_names.end())
            return {false, true};

        ident->setShortName(it->second);
        return {true, false};
    }

    if (node->as<ASTLiteral>() != nullptr)
        return {true, false};

    auto * func = node->as<ASTFunction>();
    if (func && (func->name == "and" || func->name == "or"))
    {
        bool modified = removeUnknownChildren(func->arguments->children, known_names);
        /// all children removed, current node can be removed too
        if (func->arguments->children.empty())
            return {false, true};

        /// Removing a disjunct would narrow the remote filter. Keep the whole disjunction local.
        if (func->name == "or" && modified)
            return {false, true};

        if (func->arguments->children.size() == 1)
        {
            /// if only one child left, pull it on top level
            node = func->arguments->children[0];
            return {true, true};
        }
        return {true, modified};
    }

    for (auto & child : node->children)
    {
        auto result = removeUnknownSubexpressions(child, known_names);
        /// A modified child below a non-boolean node, for example `not`, may invert a widened
        /// predicate into a narrower one. Keep the whole expression local in that case.
        if (!result.keep || result.modified)
            return {false, true};
    }
    return {true, false};
}

// When a query references an external table such as table from MySQL database,
// the corresponding table storage has to execute the relevant part of the query. We
// send the query to the storage as AST. Before that, we have to remove the conditions
// that reference other tables from `WHERE`, so that the external engine is not confused
// by the unknown columns.
SourceColumnNames getSourceColumnNames(
    const ASTSelectQuery & select,
    const NamesAndTypesList & available_columns,
    const StorageID & source_storage_id,
    const NameSet & local_only_columns = {})
{
    NameSet source_table_names{source_storage_id.table_name, source_storage_id.getFullNameNotQuoted()};

    /// Collect the qualifiers under which this storage can be referenced in the query: the table name, the
    /// fully qualified name and the alias given in `FROM`. A qualifier is only usable when the query joins
    /// this storage exactly once - a self-join such as `ext AS a JOIN ext AS b` reaches this function twice
    /// with the same `StorageID`, and there is no way to tell which of the two instances is being read. In
    /// that case every qualified reference has to stay unrecognized, so that a predicate of the other side
    /// is dropped as foreign (and re-applied locally) instead of being pushed down to the wrong instance.
    std::vector<String> qualifiers;
    size_t source_table_expressions = 0;
    if (const auto & tables_ast = select.tables())
    {
        if (const auto * tables = tables_ast->as<ASTTablesInSelectQuery>())
        {
            for (const auto & child : tables->children)
            {
                const auto * tables_element = child->as<ASTTablesInSelectQueryElement>();
                const auto * table_expression = tables_element && tables_element->table_expression
                    ? tables_element->table_expression->as<ASTTableExpression>()
                    : nullptr;
                const auto * table_identifier = table_expression && table_expression->database_and_table_name
                    ? table_expression->database_and_table_name->as<ASTIdentifier>()
                    : nullptr;
                if (table_identifier && source_table_names.contains(table_identifier->name()))
                {
                    ++source_table_expressions;
                    qualifiers.push_back(table_identifier->tryGetAlias());
                    qualifiers.push_back(table_identifier->shortName());
                }
            }
        }
    }

    if (source_table_expressions > 1)
        source_table_names.clear();
    else
        source_table_names.insert(qualifiers.begin(), qualifiers.end());

    SourceColumnNames source_columns;
    auto add_source_column = [&](const String & column_name)
    {
        source_columns.emplace(column_name, column_name);
        for (const auto & source_table_name : source_table_names)
            if (!source_table_name.empty())
                source_columns.emplace(source_table_name + "." + column_name, column_name);
    };

    for (const auto & column : available_columns)
        add_source_column(column.name);
    for (const auto & column_name : local_only_columns)
        add_source_column(column_name);

    return source_columns;
}

RemoveUnknownSubexpressionsResult removeUnknownSubexpressionsFromWhere(ASTPtr & node, const SourceColumnNames & known_names)
{
    if (!node)
        return {false, false};

    if (auto * expr_list = node->as<ASTExpressionList>(); expr_list && !expr_list->children.empty())
    {
        /// traverse expression list on top level
        bool modified = removeUnknownChildren(expr_list->children, known_names);
        return {!expr_list->children.empty(), modified};
    }
    return removeUnknownSubexpressions(node, known_names);
}

/// The SELECT list is evaluated locally, and the LIMIT of the original query is applied to its
/// result, not to the rows read from the external table. So the push-down is only correct when
/// every expression in the SELECT list maps one source row to one result row. Aggregate functions
/// (`SELECT sum(column) FROM t LIMIT 1` reads the whole table and returns a single row), window
/// functions (they are computed over a whole partition of the source rows) and `arrayJoin` (it
/// multiplies the rows) all break this, so they disable the push-down. Note that a subquery in the
/// SELECT list is scalar and could not change the number of rows, but it is traversed as well -
/// rejecting such a query merely loses the optimization.
bool isRowPreservingExpressionImpl(const IAST & node, UnorderedSetWithMemoryTracking<String> & visited_udfs)
{
    checkStackSize();

    if (const auto * function = node.as<ASTFunction>())
    {
        if (function->isWindowFunction() || function->window_definition || !function->window_name.empty())
            return false;

        /// The name is compared after resolving the aliases of ordinary functions: `arrayJoin` can
        /// also be spelled as its case-insensitive alias `unnest`. `TreeRewriter` normalizes the
        /// names before this code runs, but not when `normalize_function_names` is disabled and not
        /// for a secondary query of a distributed one, so the alias has to be resolved here as well.
        if (getFunctionCanonicalNameIfAny(function->name) == "arrayJoin")
            return false;

        if (AggregateFunctionFactory::instance().isAggregateFunctionName(function->name))
            return false;

        /// A SQL UDF is inlined into the query before it is executed, so whatever its body does
        /// to the number of rows, the query does as well. The verdict must not depend on whether
        /// the inlining has already happened for the AST at hand, so the body is inspected here.
        /// Each body is walked at most once, so that a cycle among them cannot recurse forever.
        auto udf_body = canBeUserDefinedSQLFunctionCall(*function) ? UserDefinedSQLFunctionFactory::instance().tryGet(function->name) : nullptr;
        if (udf_body && visited_udfs.insert(function->name).second
            && !isRowPreservingExpressionImpl(*udf_body, visited_udfs))
            return false;
    }

    for (const auto & child : node.children)
    {
        if (!isRowPreservingExpressionImpl(*child, visited_udfs))
            return false;
    }

    return true;
}

/// Whether evaluating the expression keeps the number of rows: it contains no `arrayJoin` (under
/// any spelling, and also not inside the body of a SQL UDF it calls), no aggregate function and
/// no window function.
bool isRowPreservingExpression(const ASTPtr & node)
{
    UnorderedSetWithMemoryTracking<String> visited_udfs;
    return isRowPreservingExpressionImpl(*node, visited_udfs);
}

/// Returns the value of a `UInt64` literal, if the expression is one.
std::optional<UInt64> getUInt64LiteralValue(const ASTPtr & node)
{
    const auto * literal = node->as<ASTLiteral>();
    if (literal && literal->value.getType() == Field::Types::UInt64)
        return literal->value.safeGet<UInt64>();
    return {};
}

/// An explicit allow-list of query shapes for which the LIMIT can be pushed down to the
/// external database: a plain single-table SELECT, optionally with a WHERE clause (which
/// must additionally be copied to the external query without changes - checked separately),
/// an OFFSET (the rows it skips are read remotely as well, so the pushed-down limit is
/// `offset + length`) and a SETTINGS clause (it does not change the data). Everything else
/// (DISTINCT, GROUP BY, ORDER BY, HAVING, LIMIT BY, WITH TIES, JOIN, ARRAY JOIN, SAMPLE,
/// FINAL, SHUFFLE, ...) is applied locally after reading from the external table, so limiting the
/// result remotely could change it. Note that some of these modifiers are flags on
/// `ASTSelectQuery` rather than children, and some are hidden inside the TABLES child, so
/// children alone are not a complete proxy and the flags and the table expression are
/// checked explicitly.
bool isLimitPushDownSafe(const ASTSelectQuery & query)
{
    if (query.distinct || query.group_by_all || query.group_by_with_totals || query.order_by_all
        || query.limit_with_ties || query.limit_by_all || query.shuffle)
        return false;

    /// Every JOIN and ARRAY JOIN is a separate element of the TABLES list.
    if ((query.tables() && query.tables()->children.size() > 1) || query.final() || query.sampleSize())
        return false;

    for (const auto & child : query.children)
    {
        if (child != query.select() && child != query.tables() && child != query.where()
            && child != query.limitLength() && child != query.limitOffset() && child != query.settings())
            return false;
    }

    /// The SELECT list may also change the number of rows or aggregate them, even when the query
    /// has no other clauses at all.
    if (query.select() && !isRowPreservingExpression(query.select()))
        return false;

    return true;
}

bool containsSourceColumn(const ASTPtr & node, const SourceColumnNames & source_columns)
{
    if (!node)
        return false;

    if (const auto * ident = node->as<ASTIdentifier>(); ident && source_columns.contains(ident->name()))
        return true;

    for (const auto & child : node->children)
        if (containsSourceColumn(child, source_columns))
            return true;

    return false;
}

String transformQueryForExternalDatabaseImpl(
    ASTPtr clone_query,
    const Names & used_columns,
    const NamesAndTypesList & available_columns,
    IdentifierQuotingStyle identifier_quoting_style,
    LiteralEscapingStyle literal_escaping_style,
    const String & database,
    const String & table,
    const StorageID & source_storage_id,
    ContextPtr context,
    std::optional<size_t> limit,
    const NameSet & unsupported_functions,
    const NameSet & local_only_columns,
    bool require_dialect_neutral_literals,
    bool allow_limit_push_down,
    std::optional<size_t> * limit_for_caller,
    const ExternalDatabaseLiteralConverter & literal_converter)
{
    bool strict = context->getSettingsRef()[Setting::external_table_strict_query];
    bool push_down_limit = allow_limit_push_down && context->getSettingsRef()[Setting::external_storage_push_down_limit];

    if (!push_down_limit)
        limit.reset();

    auto select = make_intrusive<ASTSelectQuery>();

    const auto & original_select = clone_query->as<ASTSelectQuery &>();

    /// The LIMIT can be pushed down only if everything that is logically applied before it
    /// is reproduced in the external query without changes: the query shape must pass the
    /// allow-list, and the WHERE clause (if any) must be copied unchanged (checked below).
    bool limit_push_down_allowed = push_down_limit && isLimitPushDownSafe(original_select);
    bool where_fully_copied = true;

    select->replaceDatabaseAndTable(database, table);

    auto select_expr_list = make_intrusive<ASTExpressionList>();
    for (const auto & name : used_columns)
        select_expr_list->children.push_back(make_intrusive<ASTIdentifier>(name));

    select->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_expr_list));

    /** If there was WHERE,
      * copy it to transformed query if it is compatible,
      * or if it is AND expression,
      * copy only compatible parts of it.
      */

    ASTPtr original_where = original_select.where();
    if (const auto & original_prewhere = original_select.prewhere())
        original_where = original_where ? makeASTOperator("and", original_where, original_prewhere) : original_prewhere;

    /// Since WHERE subexpressions are removed "in-place" (keeping pointers to externally-known subexpressions),
    /// we can check if the original WHERE is fully copied by comparing the ASTs' dumps.
    std::string dumped_original_where;
    if (limit_push_down_allowed && original_where)
    {
        dumped_original_where = original_where->dumpTree();
        where_fully_copied = false;
    }

    const auto source_columns = getSourceColumnNames(original_select, available_columns, source_storage_id, local_only_columns);
    const bool where_contains_source_column = containsSourceColumn(original_where, source_columns);

    /// First remove predicates belonging to other sources. Such predicates are evaluated by the
    /// outer query and must not make strict mode reject a valid remote filter.
    auto foreign_where_result = removeUnknownSubexpressionsFromWhere(original_where, source_columns);
    if (!foreign_where_result.keep)
    {
        if (strict && where_contains_source_column)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Query contains expressions that cannot be pushed down (and external_table_strict_query=true)");
        original_where.reset();
    }

    NamesAndTypesList pushdown_columns;
    for (const auto & column : available_columns)
        if (!local_only_columns.contains(column.name))
            pushdown_columns.push_back(column);
    auto pushdown_source_columns = getSourceColumnNames(original_select, pushdown_columns, source_storage_id);
    auto where_result = removeUnknownSubexpressionsFromWhere(original_where, pushdown_source_columns);

    if (strict && where_result.modified)
    {
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Query contains expressions that cannot be pushed down (and external_table_strict_query=true)");
    }

    if (original_where && where_result.keep)
    {
        replaceConstantExpressions(original_where, context, available_columns, /* keep_constants_with_time_zone= */ static_cast<bool>(literal_converter));

        /// Replace like WHERE 1 AND 1 to WHERE 1 = 1 AND 1 = 1
        ReplaceLiteralToExprVisitor::Data replace_literal_to_expr_data;
        ReplaceLiteralToExprVisitor(replace_literal_to_expr_data).visit(original_where);

        if (isCompatible(original_where, literal_escaping_style, pushdown_columns, RowValueContext::BooleanPredicate, unsupported_functions,
                         require_dialect_neutral_literals, literal_converter))
        {
            if (limit_push_down_allowed && original_where->dumpTree() == dumped_original_where)
                where_fully_copied = true;
            select->setExpression(ASTSelectQuery::Expression::WHERE, ASTPtr(original_where));
        }
        else if (strict)
        {
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Query contains non-compatible expressions (and external_table_strict_query=true)");
        }
        else if (auto * function = original_where->as<ASTFunction>())
        {
            if (function->name == "and" || function->name == "tuple")
            {
                auto new_function_and = makeASTOperator("and");
                std::queue<const ASTFunction *> predicates;
                predicates.push(function);

                while (!predicates.empty())
                {
                    const auto * func = predicates.front();
                    predicates.pop();

                    for (auto & elem : func->arguments->children)
                    {
                        if (isCompatible(elem, literal_escaping_style, pushdown_columns, RowValueContext::BooleanPredicate,
                                         unsupported_functions, require_dialect_neutral_literals, literal_converter))
                            new_function_and->arguments->children.push_back(elem);
                        else if (const auto * child = elem->as<ASTFunction>(); child && (child->name == "and" || child->name == "tuple"))
                            predicates.push(child);
                    }
                }

                if (new_function_and->arguments->children.size() == 1)
                    select->setExpression(ASTSelectQuery::Expression::WHERE, std::move(new_function_and->arguments->children[0]));
                else if (new_function_and->arguments->children.size() > 1)
                    select->setExpression(ASTSelectQuery::Expression::WHERE, std::move(new_function_and));
            }
        }
    }
    else if (strict && original_where)
    {
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Query contains non-compatible expressions '{}' (and external_table_strict_query=true)",
                        original_where->formatForErrorMessage());
    }

    auto * literal_expr = typeid_cast<ASTLiteral *>(original_where.get());
    UInt64 value = 0;
    if (literal_expr && literal_expr->value.tryGet<UInt64>(value) && (value == 0 || value == 1))
    {
        /// WHERE 1 -> WHERE 1=1, WHERE 0 -> WHERE 1=0.
        if (value)
            original_where = makeASTOperator("equals", make_intrusive<ASTLiteral>(1), make_intrusive<ASTLiteral>(1));
        else
            original_where = makeASTOperator("equals", make_intrusive<ASTLiteral>(1), make_intrusive<ASTLiteral>(0));
        select->setExpression(ASTSelectQuery::Expression::WHERE, std::move(original_where));
    }

    if (auto where = select->where())
    {
        addNullTestsToRowValueIN(where, Polarity::Positive, pushdown_columns);
        select->setExpression(ASTSelectQuery::Expression::WHERE, std::move(where));
    }

    auto limit_len_expr = original_select.limitLength();
    if (limit_push_down_allowed && where_fully_copied && limit_len_expr)
    {
        if (auto limit_len = getUInt64LiteralValue(limit_len_expr))
        {
            /// The OFFSET is applied locally, so the rows it skips have to be read from the external
            /// table as well: the limit sent remotely is `offset + length`. An OFFSET that is not a
            /// UInt64 literal (it is not known here) disables the push-down entirely.
            bool limit_is_known = true;
            UInt64 limit_with_offset = *limit_len;

            if (auto limit_offset_expr = original_select.limitOffset())
            {
                auto limit_offset = getUInt64LiteralValue(limit_offset_expr);
                limit_is_known = limit_offset && !common::addOverflow(limit_with_offset, *limit_offset, limit_with_offset);
            }

            if (limit_is_known)
            {
                if (limit.has_value())
                    limit = std::min<size_t>(limit.value(), limit_with_offset);
                else
                    limit = limit_with_offset;
            }
        }
    }

    /// A `LIMIT` in ClickHouse is any `UInt64` (for example MySQL's "all rows" idiom,
    /// `LIMIT 18446744073709551615`), while PostgreSQL and SQLite accept only a signed 64-bit value and
    /// fail on a larger one (`bigint out of range`, `datatype mismatch`). A limit that large does not
    /// cut off the rows of any table, so it is not sent to the external database at all.
    if (limit && *limit <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
    {
        /// A dialect without the `LIMIT` clause: the caller writes the limit in its own syntax.
        if (limit_for_caller)
            *limit_for_caller = limit;
        else
            select->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, make_intrusive<ASTLiteral>(*limit));
    }

    /// This is done after the `LIMIT` is decided: the filter selects the rows that the original one selects
    /// from the values ClickHouse reads, so it does not make the push-down of the `LIMIT` wrong, while it
    /// would no longer be equal to the original one. The filter itself can be replaced, so it is set again.
    if (literal_escaping_style == LiteralEscapingStyle::PostgreSQL)
    {
        if (ASTPtr where = select->where())
        {
            quoteZeroAndOneComparedWithUInt8Column(
                where, pushdown_columns, context->getSettingsRef()[Setting::transform_null_in], FilterPolarity::Positive);
            select->setExpression(ASTSelectQuery::Expression::WHERE, std::move(where));
        }
    }

    ASTPtr select_ptr = select;
    dropAliases(select_ptr);
    IdentifierQuotingRule identifier_quoting_rule = IdentifierQuotingRule::Always;
    WriteBufferFromOwnString out;
    IAST::FormatSettings settings(
        /*one_line=*/true,
        /*identifier_quoting_rule=*/identifier_quoting_rule,
        /*identifier_quoting_style=*/identifier_quoting_style,
        /*show_secrets_=*/true,
        /*literal_escaping_style=*/literal_escaping_style);

    select->format(out, settings);

    return out.str();
}

/// The `LIMIT` of the query can be pushed down to the external database only if every filter that is
/// logically applied before it is also sent to the external database. A filter that is applied locally,
/// on top of the rows read from the external table, runs before the query's `LIMIT`, so truncating the
/// remote result could discard rows that this filter would have kept, and the query would return fewer
/// rows than it should. Not every such filter is a part of the query AST that is rewritten here:
/// `additional_table_filters` and row policies are carried in `SelectQueryInfo` (or, with the analyzer,
/// are added by the planner as a separate filter step) instead, so they are checked explicitly.
bool hasLocalFilterAppliedBeforeLimit(const SelectQueryInfo & query_info, const ContextPtr & context)
{
    if (query_info.additional_filter_ast || !query_info.filter_asts.empty() || query_info.row_level_filter || query_info.prewhere_info)
        return true;

    /// The analyzer adds the custom-key parallel-replicas predicate as a planner filter step instead
    /// of storing it in `SelectQueryInfo`. It is applied before `LIMIT`, so it cannot be combined
    /// with a remote limit push-down.
    if (context->canUseParallelReplicasCustomKey()
        && context->getSettingsRef()[Setting::parallel_replicas_count] > 1)
        return true;

    /// With the analyzer, the row policy filter is resolved by the planner and is not reflected in `query_info`.
    if (query_info.table_expression)
    {
        const auto * table_node = query_info.table_expression->as<TableNode>();
        const auto & storage = table_node ? table_node->getStorage() : nullptr;
        if (storage)
        {
            const auto storage_id = storage->getStorageID();
            if (storage_id.hasDatabase())
            {
                auto row_policy_filter = context->getRowPolicyFilter(
                    storage_id.getDatabaseName(), storage_id.getTableName(), RowPolicyFilterType::SELECT_FILTER);
                if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
                    return true;
            }
        }
    }

    return false;
}

}

String transformQueryForExternalDatabase(
    const SelectQueryInfo & query_info,
    const Names & column_names,
    const NamesAndTypesList & available_columns,
    IdentifierQuotingStyle identifier_quoting_style,
    LiteralEscapingStyle literal_escaping_style,
    const String & database,
    const String & table,
    const StorageID & source_storage_id,
    ContextPtr context,
    std::optional<size_t> limit,
    const NameSet & unsupported_functions,
    const NameSet & local_only_columns,
    bool require_dialect_neutral_literals,
    bool allow_limit_push_down,
    std::optional<size_t> * limit_for_caller,
    const ExternalDatabaseLiteralConverter & literal_converter)
{
    allow_limit_push_down = allow_limit_push_down && !hasLocalFilterAppliedBeforeLimit(query_info, context);

    if (!query_info.syntax_analyzer_result)
    {
        if (!query_info.query_tree)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Query is not analyzed: no query tree");
        if (!query_info.planner_context)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Query is not analyzed: no planner context");
        if (!query_info.table_expression)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Query is not analyzed: no table expression");

        if (column_names.empty())
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "No column names for query '{}' to external table '{}.{}'",
                            query_info.query_tree->formatASTForErrorMessage(), database, table);

        auto clone_query = getASTForExternalDatabaseFromQueryTree(
            context, query_info.query_tree, query_info.table_expression,
            /* date_time_constants_as_points_in_time= */ static_cast<bool>(literal_converter));

        return transformQueryForExternalDatabaseImpl(
            clone_query,
            column_names,
            available_columns,
            identifier_quoting_style,
            literal_escaping_style,
            database,
            table,
            source_storage_id,
            context,
            limit,
            unsupported_functions,
            local_only_columns,
            require_dialect_neutral_literals,
            allow_limit_push_down,
            limit_for_caller,
            literal_converter);
    }

    auto clone_query = query_info.query->clone();
    return transformQueryForExternalDatabaseImpl(
        clone_query,
        query_info.syntax_analyzer_result->requiredSourceColumns(),
        available_columns,
        identifier_quoting_style,
        literal_escaping_style,
        database,
        table,
        source_storage_id,
        context,
        limit,
        unsupported_functions,
        local_only_columns,
        require_dialect_neutral_literals,
        allow_limit_push_down,
        limit_for_caller,
        literal_converter);
}

void rejectOuterFilterForQueryBackedExternalSourceIfStrict(
    const SelectQueryInfo & query_info,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context,
    const StorageID & source_storage_id,
    const NameSet & local_only_columns)
{
    if (!context->getSettingsRef()[Setting::external_table_strict_query])
        return;

    /// Reconstruct the outer query the same way `transformQueryForExternalDatabase` does, and check whether it
    /// carries a filter on the source. For a query-backed source the user's query is passed to the external
    /// database verbatim, so such a filter could only be applied locally - which `external_table_strict_query`
    /// forbids.
    ASTPtr clone_query;
    if (!query_info.syntax_analyzer_result)
    {
        /// The analyzer has not produced an AST yet; nothing to inspect if the query tree is unavailable.
        if (!query_info.query_tree || !query_info.table_expression)
            return;
        clone_query = getASTForExternalDatabaseFromQueryTree(context, query_info.query_tree, query_info.table_expression);
    }
    else if (query_info.query)
    {
        clone_query = query_info.query->clone();

        /// The old analyzer leaves the complete outer query in `query`. Prune predicates belonging to other
        /// joined sources exactly as `transformQueryForExternalDatabase` does before checking whether a filter
        /// remains for this source. A filter on a different table is evaluated outside this source and must not
        /// make a query-backed external table fail under `external_table_strict_query`.
        ///
        /// The pruning drops a subtree not only when it is foreign, but also when a predicate on this source
        /// shares it with a foreign child (`id IN (SELECT ... FROM other)`, `id = 1 OR other.flag`,
        /// `NOT (id = 1 AND other.flag)`): such a predicate cannot be pushed down, so it stays a local filter
        /// over the source's rows - exactly what strict mode forbids. Like the table-backed path
        /// (`transformQueryForExternalDatabaseImpl`), remember before pruning whether the dropped clause
        /// mentioned a column of this source, otherwise the check below would see no filter at all.
        auto & select = clone_query->as<ASTSelectQuery &>();
        const auto source_columns = getSourceColumnNames(select, available_columns, source_storage_id, local_only_columns);
        bool dropped_filter_on_source = false;
        auto prune = [&](ASTPtr & clause)
        {
            if (!clause)
                return;

            const bool clause_filters_on_source = containsSourceColumn(clause, source_columns);
            if (!removeUnknownSubexpressionsFromWhere(clause, source_columns).keep)
            {
                dropped_filter_on_source |= clause_filters_on_source;
                clause.reset();
            }
        };

        if (select.where())
            prune(select.refWhere());
        if (select.prewhere())
            prune(select.refPrewhere());

        if (dropped_filter_on_source)
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "The query contains a filter that cannot be pushed down to the external database, because the data "
                "source is a query passed to it as is (and external_table_strict_query=true). Move the filter inside "
                "the passed query, or disable external_table_strict_query.");
    }
    else
        return;

    const auto * select = clone_query->as<ASTSelectQuery>();
    if (!select)
        return;

    /// Only a predicate over the source's own columns is a filter the user expects to be pushed down.
    /// A surviving predicate that references no column of this source is not a filter on the source at
    /// all: it is either constant-true (`WHERE 1`, `WHERE 1 = 1`) or a source-free condition such as
    /// `WHERE 1 = 1 AND other_table.x = 1` left over after the predicates of other sources were pruned.
    /// Such a predicate is evaluated locally over whatever the passed query returns, and rejecting it
    /// would make `external_table_strict_query` fail queries that push nothing down in the first place.
    const auto source_columns = getSourceColumnNames(*select, available_columns, source_storage_id, local_only_columns);

    auto filters_on_source = [&](const ASTPtr & node) { return node && containsSourceColumn(node, source_columns); };

    if (filters_on_source(select->where()) || filters_on_source(select->prewhere()))
        throw Exception(
            ErrorCodes::INCORRECT_QUERY,
            "The query contains a filter that cannot be pushed down to the external database, because the data "
            "source is a query passed to it as is (and external_table_strict_query=true). Move the filter inside "
            "the passed query, or disable external_table_strict_query.");
}

static void normalizeSubqueryForExternalDatabaseImpl(ASTPtr & node, LiteralEscapingStyle literal_escaping_style, RowValueContext row_value_context)
{
    if (!node)
        return;
    /// The AST comes from a user query, so its depth is unbounded - fail with `TOO_DEEP_RECURSION`
    /// instead of exhausting the stack.
    checkStackSize();
    if (auto * function = node->as<ASTFunction>())
    {
        /// When the analyzer re-serializes the subquery argument from its query tree,
        /// `ConstantNode::toAST` wraps a literal whose inferred type does not survive the text
        /// round trip in an internal `_CAST` call: `(2, 'y')` comes back as
        /// `_CAST((2, 'y'), 'Tuple(UInt8, String)')`. `_CAST` is ClickHouse-internal and must not
        /// reach the external database - unwrap it back to the literal, which is exactly what the
        /// user wrote (the type annotation is meaningless for the external database anyway).
        if (function->name == "_CAST" && function->arguments && function->arguments->children.size() == 2
            && function->arguments->children[0]->as<ASTLiteral>())
        {
            const auto * type_literal = function->arguments->children[1]->as<ASTLiteral>();
            if (type_literal && type_literal->value.getType() == Field::Types::String)
            {
                node = function->arguments->children[0];
                normalizeSubqueryForExternalDatabaseImpl(node, literal_escaping_style, row_value_context);
                return;
            }
        }

        wrapSingleRowTupleSetForINNode(*function);

        /// `tuple` with at least two arguments has the plain parenthesized form `(a, b)` that
        /// MySQL / PostgreSQL / SQLite understand as a row value, but only when formatted as an
        /// operator and only in a row-value position; the function-call form `tuple(a, b)` is
        /// ClickHouse syntax everywhere. With fewer than two arguments (and for `array` / `map`)
        /// there is no such form at all, so the re-serialized subquery would not be parseable by
        /// the external database - reject it instead of sending broken SQL.
        if (function->name == "tuple")
        {
            /// In a boolean position a tuple is not a row value but ClickHouse's list-of-predicates
            /// form (`WHERE (a > 0, b > 10)`), and no external database accepts a row value as a
            /// condition anyway (PostgreSQL: "argument of WHERE must be type boolean, not type
            /// record"). Lower it to a conjunction, exactly as the predicate-pushdown path does.
            if (row_value_context == RowValueContext::BooleanPredicate
                && function->arguments && !function->arguments->children.empty())
            {
                if (function->arguments->children.size() == 1)
                {
                    node = function->arguments->children[0];
                }
                else
                {
                    function->name = "and";
                    /// `AND` only has the operator text form (`and(...)` is ClickHouse syntax).
                    function->setIsOperator(true);
                }
                normalizeSubqueryForExternalDatabaseImpl(node, literal_escaping_style, RowValueContext::BooleanPredicate);
                return;
            }

            if (!function->arguments || function->arguments->children.size() < 2)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot format a tuple with fewer than two elements for the external database: "
                    "it can only be written in ClickHouse-specific syntax. Rewrite the query passed "
                    "to the external database without it");
            if (!rowValueIsAllowedHere(row_value_context, literal_escaping_style))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot format a tuple for the external database: the row value ('x', 'y') is "
                    "only valid as an operand of a comparison or IN there. Rewrite the query passed "
                    "to the external database without it");
            function->setIsOperator(true);
            /// The elements of an `IN` set are rows; the elements of a row are plain values.
            auto element_context = argumentRowValueContext(function->name, 0, row_value_context);
            for (auto & child : function->arguments->children)
                normalizeSubqueryForExternalDatabaseImpl(child, literal_escaping_style, element_context);
            return;
        }

        if (function->name == "array" || function->name == "map")
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot format {} for the external database: it has no syntax for such values. "
                "Rewrite the query passed to the external database without it",
                function->name == "array" ? "an array" : "a map");
        }

        if ((function->name == "in" || function->name == "notIn")
            && function->arguments && function->arguments->children.size() == 2)
        {
            normalizeSubqueryForExternalDatabaseImpl(function->arguments->children[0], literal_escaping_style, RowValueContext::RowValue);
            normalizeSubqueryForExternalDatabaseImpl(function->arguments->children[1], literal_escaping_style, RowValueContext::INSet);
            return;
        }

        /// The operands of a comparison may be row values. `isNotDistinctFrom` is the NULL-safe
        /// equality `<=>`, which MySQL accepts for row values just like the other comparisons.
        if ((function->name == "equals" || function->name == "notEquals"
             || function->name == "less" || function->name == "greater"
             || function->name == "lessOrEquals" || function->name == "greaterOrEquals"
             || function->name == "isNotDistinctFrom")
            && function->arguments)
        {
            for (auto & child : function->arguments->children)
                normalizeSubqueryForExternalDatabaseImpl(child, literal_escaping_style, RowValueContext::RowValue);
            return;
        }

        /// The operands of `AND` / `OR` / `NOT` are boolean positions themselves - a row value is
        /// not accepted there by any external database, but a tuple there is ClickHouse's
        /// list-of-predicates form and is lowered to a conjunction (see the `tuple` branch above).
        if ((function->name == "and" || function->name == "or" || function->name == "not")
            && function->arguments)
        {
            for (auto & child : function->arguments->children)
                normalizeSubqueryForExternalDatabaseImpl(child, literal_escaping_style, RowValueContext::BooleanPredicate);
            return;
        }

        if (function->name.empty())
        {
            /// The parentheses-only wrapper added by `wrapSingleRowTupleSetForINNode` is
            /// transparent: the wrapped node keeps the position of the wrapper itself.
            if (function->arguments)
                for (auto & child : function->arguments->children)
                    normalizeSubqueryForExternalDatabaseImpl(child, literal_escaping_style, row_value_context);
            return;
        }
    }
    else if (const auto * literal = node->as<ASTLiteral>())
    {
        /// SQLite parses ClickHouse's unquoted `inf` and `nan` spellings as identifiers rather
        /// than numeric literals. Query-backed external sources are sent to SQLite as is, so
        /// reject these values instead of generating SQL that SQLite cannot execute.
        if (literal_escaping_style == LiteralEscapingStyle::SQLite && fieldHasNonFiniteFloatingPointValue(literal->value))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot format a non-finite floating-point literal for SQLite. Rewrite the query passed to the external database without it");

        /// The literal carrier of a row value (the parser folds `(1, 'x')` into a single
        /// `ASTLiteral` holding a `Tuple` field) is subject to the same restriction as the
        /// `tuple` function above: outside a row-value position its parenthesized text form
        /// is a syntax error for the external database.
        if (!rowValueIsAllowedHere(row_value_context, literal_escaping_style)
            && literal->value.getType() == Field::Types::Tuple
            && literal->value.safeGet<Tuple>().size() >= 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot format a tuple for the external database: the row value ('x', 'y') is "
                "only valid as an operand of a comparison or IN there. Rewrite the query passed "
                "to the external database without it");
        /// For PostgreSQL / SQLite the dialect field visitors reject such literals at format time
        /// (see `FieldVisitorToStringForDialect`); the `Regular` style formats them in ClickHouse-only
        /// syntax (`[...]`, `tuple(x)`) without complaint, so reject them here. The `MySQL` style is
        /// rejected here as well, to keep one error message for every caller that reads backslash escapes.
        if ((literal_escaping_style == LiteralEscapingStyle::Regular || literal_escaping_style == LiteralEscapingStyle::MySQL)
            && fieldRequiresClickHouseOnlySyntax(literal->value))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot format a literal of type {} for the external database: it can only be "
                "written in ClickHouse-specific syntax. Rewrite the query passed to the external "
                "database without it",
                literal->value.getTypeName());
    }
    if (auto * select = node->as<ASTSelectQuery>())
    {
        /// `PREWHERE` is ClickHouse-only syntax that no external database can parse; for the
        /// external database it is an ordinary filter, so lower it into `WHERE`, merging with
        /// an existing `WHERE` via `AND`.
        if (select->prewhere())
        {
            ASTPtr filter = select->prewhere();
            select->setExpression(ASTSelectQuery::Expression::PREWHERE, {});
            if (auto where = select->where())
                filter = makeASTOperator("and", std::move(filter), std::move(where));
            select->setExpression(ASTSelectQuery::Expression::WHERE, std::move(filter));
        }
        /// The filtering clauses of the subquery are boolean positions: a tuple there is
        /// ClickHouse's list-of-predicates form, not a row value (no external database accepts
        /// a row value as a condition).
        for (auto & child : node->children)
        {
            const bool is_boolean_clause = (select->where() && child == select->where())
                || (select->having() && child == select->having())
                || (select->qualify() && child == select->qualify());
            normalizeSubqueryForExternalDatabaseImpl(
                child, literal_escaping_style,
                is_boolean_clause ? RowValueContext::BooleanPredicate : RowValueContext::Disallowed);
        }
        return;
    }
    for (auto & child : node->children)
        normalizeSubqueryForExternalDatabaseImpl(child, literal_escaping_style, RowValueContext::Disallowed);
}

void normalizeSubqueryForExternalDatabase(ASTPtr & node, LiteralEscapingStyle literal_escaping_style)
{
    normalizeSubqueryForExternalDatabaseImpl(node, literal_escaping_style, RowValueContext::Disallowed);
}

}
