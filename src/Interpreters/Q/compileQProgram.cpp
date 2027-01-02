#include <Interpreters/Q/compileQProgram.h>

#include <Interpreters/Q/QCompiler.h>

#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTime64.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/Q/ASTQQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>
#include <base/scope_guard.h>

#include <unordered_set>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsUInt64 max_parser_depth;
}

namespace ErrorCodes
{
    extern const int SYNTAX_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int BAD_ARGUMENTS;
    extern const int TOO_BIG_AST;
    extern const int TOO_DEEP_RECURSION;
    extern const int ACCESS_DENIED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int TYPE_MISMATCH;
}

namespace QCompilerInternals
{

namespace
{

/// The elements copied into the generated query by the compilation that runs in this thread, see `cloneForQuery`.
/// The copies are made by helpers that build pieces of a query (`withAlias`, `QSelectBuilder::build`) all over
/// the compiler, so the budget is found through the thread instead of being passed to every one of them.
/// It is held by value (`compileProgram` sets it and puts the previous one back), and no limit means no compilation.
struct CopyBudget
{
    size_t max_elements = 0;
    size_t copied_elements = 0;
};

thread_local CopyBudget copy_budget;

[[noreturn]] void throwTooBigExpansion(size_t max_elements)
{
    throw Exception(ErrorCodes::TOO_BIG_AST,
        "The q program expands into a query of more than {} elements (see the setting `max_expanded_ast_elements`)", max_elements);
}

}

ASTPtr cloneForQuery(const ASTPtr & ast)
{
    if (copy_budget.max_elements)
    {
        /// Counting before copying keeps the work within the limit: nothing is copied once the budget is spent.
        std::vector<const IAST *> pending{ast.get()};
        while (!pending.empty())
        {
            const IAST * node = pending.back();
            pending.pop_back();
            ++copy_budget.copied_elements;
            if (copy_budget.copied_elements > copy_budget.max_elements)
                throwTooBigExpansion(copy_budget.max_elements);
            for (const auto & child : node->children)
                if (child)
                    pending.push_back(child.get());
        }
    }
    return ast->clone();
}

void throwQError(int code, size_t offset, const String & message)
{
    throw Exception(code, "{} (at position {} of the q program)", message, offset + 1);
}

ASTPtr makeIdentifier(const String & name)
{
    return make_intrusive<ASTIdentifier>(name);
}

ASTPtr makeLiteral(Field value)
{
    return make_intrusive<ASTLiteral>(std::move(value));
}

ASTPtr makeLambda(const Names & params, ASTPtr body)
{
    return makeASTLambda(params, std::move(body));
}

ASTPtr makeExpressionList(ASTs children)
{
    auto list = make_intrusive<ASTExpressionList>();
    list->children = std::move(children);
    return list;
}

ASTPtr withAlias(ASTPtr ast, const String & alias)
{
    ASTPtr result = cloneForQuery(ast);
    if (auto * with_alias = dynamic_cast<ASTWithAlias *>(result.get()))
        with_alias->setAlias(alias);
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot name the expression '{}'", alias);
    return result;
}

ASTPtr makeSubqueryTableExpression(ASTPtr query, const String & alias)
{
    auto subquery = make_intrusive<ASTSubquery>(std::move(query));
    if (!alias.empty())
        subquery->setAlias(alias);
    auto table_expression = make_intrusive<ASTTableExpression>();
    table_expression->subquery = subquery;
    table_expression->children.push_back(subquery);
    return table_expression;
}

ASTPtr makeTableIdentifierExpression(const String & database, const String & table)
{
    auto identifier = database.empty() ? make_intrusive<ASTTableIdentifier>(table) : make_intrusive<ASTTableIdentifier>(database, table);
    auto table_expression = make_intrusive<ASTTableExpression>();
    table_expression->database_and_table_name = identifier;
    table_expression->children.push_back(identifier);
    return table_expression;
}

ASTPtr QSelectBuilder::build() const
{
    auto query = make_intrusive<ASTSelectQuery>();
    query->distinct = distinct;

    ASTs columns;
    for (const auto & column : select)
        columns.push_back(column);
    if (columns.empty())
        columns.push_back(make_intrusive<ASTAsterisk>());
    query->setExpression(ASTSelectQuery::Expression::SELECT, makeExpressionList(std::move(columns)));

    if (from)
    {
        auto tables = make_intrusive<ASTTablesInSelectQuery>();
        auto element = make_intrusive<ASTTablesInSelectQueryElement>();
        element->table_expression = cloneForQuery(from);
        element->children.push_back(element->table_expression);
        tables->children.push_back(element);

        for (const auto & [table_expression, table_join] : joins)
        {
            auto join_element = make_intrusive<ASTTablesInSelectQueryElement>();
            join_element->table_join = table_join;
            join_element->table_expression = table_expression;
            join_element->children.push_back(table_join);
            join_element->children.push_back(table_expression);
            tables->children.push_back(join_element);
        }

        if (!array_join.empty())
        {
            auto array_join_ast = make_intrusive<ASTArrayJoin>();
            array_join_ast->kind = ASTArrayJoin::Kind::Inner;
            array_join_ast->expression_list = makeExpressionList(array_join);
            array_join_ast->children.push_back(array_join_ast->expression_list);
            auto array_join_element = make_intrusive<ASTTablesInSelectQueryElement>();
            array_join_element->array_join = array_join_ast;
            array_join_element->children.push_back(array_join_ast);
            tables->children.push_back(array_join_element);
        }

        query->setExpression(ASTSelectQuery::Expression::TABLES, tables);
    }

    if (where)
        query->setExpression(ASTSelectQuery::Expression::WHERE, cloneForQuery(where));
    if (!group_by.empty())
        query->setExpression(ASTSelectQuery::Expression::GROUP_BY, makeExpressionList(group_by));
    if (!order_by.empty())
    {
        ASTs elements;
        for (const auto & [expression, descending] : order_by)
        {
            auto element = make_intrusive<ASTOrderByElement>();
            element->direction = descending ? -1 : 1;
            /// A null of q is less than every other value: the nulls are the first in the ascending order
            /// and the last in the descending one.
            element->nulls_direction = -1;
            element->nulls_direction_was_explicitly_specified = true;
            element->children.push_back(expression);
            elements.push_back(element);
        }
        query->setExpression(ASTSelectQuery::Expression::ORDER_BY, makeExpressionList(std::move(elements)));
    }
    if (limit)
        query->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, cloneForQuery(limit));
    if (offset)
        query->setExpression(ASTSelectQuery::Expression::LIMIT_OFFSET, cloneForQuery(offset));
    query->normalizeChildrenOrder();

    auto result = make_intrusive<ASTSelectWithUnionQuery>();
    result->list_of_selects = makeExpressionList({query});
    result->children.push_back(result->list_of_selects);
    return result;
}

String qTypeToClickHouseType(QType type)
{
    switch (type)
    {
        case QType::Boolean: return "Bool";
        case QType::Guid: return "UUID";
        case QType::Byte: return "UInt8";
        case QType::Short: return "Int16";
        case QType::Int: return "Int32";
        case QType::Long: return "Int64";
        case QType::Real: return "Float32";
        case QType::Float: return "Float64";
        case QType::Char: return "String";
        case QType::Symbol: return "String";
        case QType::Timestamp: return "DateTime64(9, 'UTC')";
        case QType::Month: return "Date32";
        case QType::Date: return "Date32";
        case QType::Datetime: return "DateTime64(3, 'UTC')";
        case QType::Timespan: return "Time64(9)";
        case QType::Minute: return "Time";
        case QType::Second: return "Time";
        case QType::Time: return "Time64(3)";
        case QType::Mixed: break;
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The q type of general lists has no ClickHouse equivalent");
}

std::optional<QType> dataTypeToQType(const DataTypePtr & type)
{
    DataTypePtr inner = removeLowCardinalityAndNullable(type);
    if (const auto * array = typeid_cast<const DataTypeArray *>(inner.get()))
        return dataTypeToQType(array->getNestedType());

    switch (inner->getTypeId())
    {
        case TypeIndex::UInt8:
            return inner->getName() == "Bool" ? QType::Boolean : QType::Byte;
        case TypeIndex::Int8:
        case TypeIndex::Int16:
            return QType::Short;
        case TypeIndex::Int32:
        case TypeIndex::UInt16:
            return QType::Int;
        case TypeIndex::Int64:
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
            return QType::Long;
        case TypeIndex::Float32:
            return QType::Real;
        case TypeIndex::Float64:
            return QType::Float;
        case TypeIndex::String:
        case TypeIndex::FixedString:
        case TypeIndex::Enum8:
        case TypeIndex::Enum16:
            return QType::Symbol;
        case TypeIndex::Date:
        case TypeIndex::Date32:
            return QType::Date;
        case TypeIndex::DateTime:
            return QType::Datetime;
        case TypeIndex::DateTime64:
        {
            /// A datetime of q has milliseconds, and a timestamp has nanoseconds.
            const auto & datetime64 = typeid_cast<const DataTypeDateTime64 &>(*inner);
            return datetime64.getScale() > 3 ? QType::Timestamp : QType::Datetime;
        }
        case TypeIndex::Time:
            return QType::Second;
        case TypeIndex::Time64:
        {
            const auto & time64 = typeid_cast<const DataTypeTime64 &>(*inner);
            return time64.getScale() > 3 ? QType::Timespan : QType::Time;
        }
        case TypeIndex::UUID:
            return QType::Guid;
        default:
            return std::nullopt;
    }
}

size_t arrayDepth(const DataTypePtr & type, bool & is_string)
{
    DataTypePtr inner = removeLowCardinalityAndNullable(type);
    size_t depth = 0;
    while (const auto * array = typeid_cast<const DataTypeArray *>(inner.get()))
    {
        ++depth;
        inner = removeLowCardinalityAndNullable(array->getNestedType());
    }
    is_string = inner->getTypeId() == TypeIndex::String || inner->getTypeId() == TypeIndex::FixedString;
    return depth;
}

namespace
{

/// The days since 1970-01-01 to a civil date.
void civilFromDays(Int64 days, Int64 & year, Int64 & month, Int64 & day)
{
    days += 719468;
    const Int64 era = (days >= 0 ? days : days - 146096) / 146097;
    const Int64 day_of_era = days - era * 146097;
    const Int64 year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
    const Int64 day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    const Int64 mp = (5 * day_of_year + 2) / 153;
    day = day_of_year - (153 * mp + 2) / 5 + 1;
    month = mp < 10 ? mp + 3 : mp - 9;
    year = year_of_era + era * 400 + (month <= 2);
}

constexpr Int64 days_1970_to_2000 = 10957;
constexpr Int64 nanoseconds_in_day = 86'400'000'000'000;
constexpr Int64 milliseconds_in_day = 86'400'000;

Int64 floorDiv(Int64 a, Int64 b)
{
    Int64 q = a / b;
    if ((a % b != 0) && ((a < 0) != (b < 0)))
        --q;
    return q;
}

/// Splits a count of units since an epoch into the whole days and the non-negative rest of the day.
/// It does not multiply the days back, which would overflow for the first day of the 64-bit range.
void splitDays(Int64 units, Int64 units_in_day, Int64 & days, Int64 & rest)
{
    days = units / units_in_day;
    rest = units % units_in_day;
    if (rest < 0)
    {
        rest += units_in_day;
        --days;
    }
}

String formatDate(Int64 days_since_2000)
{
    Int64 year = 0;
    Int64 month = 0;
    Int64 day = 0;
    civilFromDays(days_since_2000 + days_1970_to_2000, year, month, day);
    return fmt::format("{:04}-{:02}-{:02}", year, month, day);
}

/// Formats a time of day or a duration as `[-]h:mm:ss[.fff]`. The value is a count of the units of `10^-digits` seconds
/// (seconds, milliseconds, or nanoseconds), so it is formatted in its own unit, without a conversion that could overflow.
String formatClock(Int64 units, int digits)
{
    UInt64 units_in_second = 1;
    for (int i = 0; i < digits; ++i)
        units_in_second *= 10;
    bool negative = units < 0;
    UInt64 value = negative ? static_cast<UInt64>(-(units + 1)) + 1 : static_cast<UInt64>(units);
    UInt64 fraction = value % units_in_second;
    UInt64 seconds = value / units_in_second;
    String result = fmt::format("{}{:02}:{:02}:{:02}", negative ? "-" : "", seconds / 3600, seconds / 60 % 60, seconds % 60);
    if (digits > 0)
        result += fmt::format(".{:0{}}", fraction, digits);
    return result;
}

ASTPtr typedNull(QType type)
{
    return makeASTFunction("CAST", makeLiteral(Field()), makeLiteral(Field(fmt::format("Nullable({})", qTypeToClickHouseType(type)))));
}

ASTPtr atomToAST(QType type, const QAtom & atom, size_t offset)
{
    if (atom.is_null)
    {
        if (type == QType::Symbol || type == QType::Char)
            return makeLiteral(Field(String()));
        return typedNull(type);
    }

    if (atom.infinity)
    {
        switch (type)
        {
            case QType::Float:
                return makeLiteral(Field(atom.infinity * std::numeric_limits<Float64>::infinity()));
            case QType::Real:
                return makeASTFunction("toFloat32", makeLiteral(Field(atom.infinity * std::numeric_limits<Float64>::infinity())));
            case QType::Long:
                return makeLiteral(Field(atom.infinity * std::numeric_limits<Int64>::max()));
            case QType::Int:
                return makeASTFunction("toInt32", makeLiteral(Field(static_cast<Int64>(atom.infinity) * std::numeric_limits<Int32>::max())));
            case QType::Short:
                return makeASTFunction("toInt16", makeLiteral(Field(static_cast<Int64>(atom.infinity) * std::numeric_limits<Int16>::max())));
            default:
                throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "Infinities of this type are not supported");
        }
    }

    switch (type)
    {
        case QType::Boolean:
            return makeLiteral(Field(atom.value.safeGet<Int64>() != 0));
        case QType::Byte:
            return makeASTFunction("toUInt8", makeLiteral(atom.value));
        case QType::Short:
            return makeASTFunction("toInt16", makeLiteral(atom.value));
        case QType::Int:
            return makeASTFunction("toInt32", makeLiteral(atom.value));
        case QType::Long:
        case QType::Float:
            return makeLiteral(atom.value);
        case QType::Real:
            return makeASTFunction("toFloat32", makeLiteral(atom.value));
        case QType::Char:
        case QType::Symbol:
            return makeLiteral(atom.value);
        case QType::Date:
            return makeASTFunction("toDate32", makeLiteral(Field(formatDate(atom.value.safeGet<Int64>()))));
        case QType::Month:
        {
            Int64 months = atom.value.safeGet<Int64>();
            Int64 year = 2000 + floorDiv(months, 12);
            Int64 month = months - floorDiv(months, 12) * 12 + 1;
            return makeASTFunction("toDate32", makeLiteral(Field(fmt::format("{:04}-{:02}-01", year, month))));
        }
        case QType::Timestamp:
        case QType::Datetime:
        {
            /// Nanoseconds or milliseconds since 2000.01.01, each formatted in its own unit.
            bool is_timestamp = type == QType::Timestamp;
            int digits = is_timestamp ? 9 : 3;
            Int64 days = 0;
            Int64 clock = 0;
            splitDays(atom.value.safeGet<Int64>(), is_timestamp ? nanoseconds_in_day : milliseconds_in_day, days, clock);
            String text = formatDate(days) + " " + formatClock(clock, digits);
            /// A temporal value of q is a count of units without a time zone, so it is read in UTC: in the time zone of the
            /// session, two timestamps on the opposite sides of a change of the daylight saving time would have different
            /// offsets, and their difference, or the count of nanoseconds since 2000.01.01, would change by the shift.
            return makeASTFunction("toDateTime64", makeLiteral(Field(text)), makeLiteral(Field(static_cast<UInt64>(digits))),
                makeLiteral(Field(String("UTC"))));
        }
        case QType::Timespan:
            return makeASTFunction("toTime64", makeLiteral(Field(formatClock(atom.value.safeGet<Int64>(), 9))), makeLiteral(Field(static_cast<UInt64>(9))));
        case QType::Time:
            return makeASTFunction("toTime64", makeLiteral(Field(formatClock(atom.value.safeGet<Int64>(), 3))), makeLiteral(Field(static_cast<UInt64>(3))));
        case QType::Minute:
        {
            /// The parser keeps the minutes within 32 bits, so the seconds fit.
            Int64 seconds = 0;
            if (common::mulOverflow(atom.value.safeGet<Int64>(), static_cast<Int64>(60), seconds))
                throwQError(ErrorCodes::BAD_ARGUMENTS, offset, "The literal of minutes is out of range");
            return makeASTFunction("toTime", makeLiteral(Field(formatClock(seconds, 0))));
        }
        case QType::Second:
            return makeASTFunction("toTime", makeLiteral(Field(formatClock(atom.value.safeGet<Int64>(), 0))));
        case QType::Guid:
        case QType::Mixed:
            break;
    }
    throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "Literals of this type are not supported");
}

/// The column of each row, for the columns of a table.
QValue columnValue(const NameAndTypePair & column, const QTypes & qtypes)
{
    QValue value;
    value.kind = QValueKind::Column;
    value.ast = makeIdentifier(column.name);
    value.depth = arrayDepth(column.type, value.is_string);
    if (auto it = qtypes.find(column.name); it != qtypes.end())
        value.qtype = it->second;
    else
        value.qtype = dataTypeToQType(column.type);
    /// A `String` column holds symbols, unless the table knows that it holds strings (lists of chars): a symbol is
    /// one atom, whatever the length of its name. So does a column of lists of `String`, like `s:(("abc";"de");("f";"gh"))`.
    if (value.qtype == QType::Symbol)
        value.is_string = false;
    return value;
}

/// The q types that the types of the columns do not tell: a month, a minute, and a string (a `String` is a symbol otherwise).
QTypes untoldQTypes(const NamesAndTypesList & columns, const QTypes & qtypes)
{
    QTypes result;
    for (const auto & column : columns)
    {
        auto it = qtypes.find(column.name);
        if (it == qtypes.end())
            continue;
        auto told = dataTypeToQType(column.type);
        if ((told == QType::Date && it->second == QType::Month) || (told == QType::Second && it->second == QType::Minute)
            || (told == QType::Symbol && it->second == QType::Char))
            result.emplace(column.name, it->second);
    }
    return result;
}

bool isAggregateFunctionName(const String & name)
{
    return AggregateFunctionFactory::instance().isAggregateFunctionName(name);
}

/// Makes the aggregate functions of an expression the window functions over a partition: an aggregate as a column,
/// such as `update m: avg x by g from t`.
///
/// With `ordered`, the window is ordered by the number of the row (`__qrow`), and its frame is the whole partition.
/// The values are the same, but the rows keep their order: ClickHouse sorts the rows by the keys of the partition,
/// and the result is sorted back by `__qrow`, which is the number of the row before that sorting only if the sorting
/// needs it (a function that a sorting does not need is calculated after it). And the aggregates that depend on
/// the order of the rows, such as `first`, see the rows in their order.
void windowizeImpl(ASTPtr & ast, const ASTs & partition, bool ordered)
{
    checkStackSize();
    auto * function = ast->as<ASTFunction>();
    if (!function)
        return;
    if (function->isWindowFunction())
        return;
    /// The body of a lambda can capture an aggregate of the columns: `1 2+sum x` is
    /// `arrayMap(__qx1 -> plus(__qx1, sum(x)), [1, 2])`. Its parameters are not touched.
    if (isASTLambdaFunction(*function))
    {
        if (function->arguments && function->arguments->children.size() == 2)
            windowizeImpl(function->arguments->children[1], partition, ordered);
        return;
    }

    if (isAggregateFunctionName(function->name))
    {
        auto definition = make_intrusive<ASTWindowDefinition>();
        if (!partition.empty())
        {
            ASTs keys;
            for (const auto & key : partition)
                keys.push_back(cloneForQuery(key));
            definition->partition_by = makeExpressionList(std::move(keys));
            definition->children.push_back(definition->partition_by);
        }
        if (ordered)
        {
            auto order = make_intrusive<ASTOrderByElement>();
            order->direction = 1;
            order->nulls_direction = 1;
            order->children.push_back(makeIdentifier("__qrow"));
            definition->order_by = makeExpressionList({order});
            definition->children.push_back(definition->order_by);

            definition->frame_is_default = false;
            definition->frame_type = WindowFrameType::ROWS;
            definition->frame_begin_type = WindowFrameBoundaryType::Unbounded;
            definition->frame_begin_preceding = true;
            definition->frame_end_type = WindowFrameBoundaryType::Unbounded;
            definition->frame_end_preceding = false;
        }
        function->setIsWindowFunction(true);
        function->window_definition = definition;
        function->children.push_back(definition);
        return;
    }

    if (function->arguments)
        for (auto & argument : function->arguments->children)
            windowizeImpl(argument, partition, ordered);
}

/// The names in `names` made unique by suffixes, as q does for the columns of a result: `x`, `x1`, `x2`.
void makeNamesUnique(Names & names)
{
    std::unordered_set<String> seen;
    for (auto & name : names)
    {
        if (seen.insert(name).second)
            continue;
        for (size_t i = 1;; ++i)
        {
            String candidate = name + std::to_string(i);
            if (seen.insert(candidate).second)
            {
                name = candidate;
                break;
            }
        }
    }
}

const QNode * functionNode(const QNode & apply)
{
    return apply.children.empty() ? nullptr : apply.children[0].get();
}

}

String deriveColumnName(const QNodePtr & node)
{
    checkStackSize();
    if (!node)
        return "x";
    switch (node->kind)
    {
        case QNodeKind::Name:
        {
            String name = node->name;
            if (!name.empty() && name[0] != '.')
            {
                size_t dot = name.rfind('.');
                if (dot != String::npos)
                    name = name.substr(dot + 1);
            }
            if (name == "i" || name.empty() || name[0] == '.')
                return "x";
            return name;
        }
        case QNodeKind::Assign:
            return node->name;
        case QNodeKind::Apply:
        {
            const QNode * function = functionNode(*node);
            if (node->children.size() < 2)
                return "x";
            if (function && function->kind == QNodeKind::Verb)
            {
                /// A glyph names by its leftmost argument, except those whose left argument is a parameter.
                bool names_right = function->name.size() == 1 && std::string_view("#_^$@.").contains(function->name[0]);
                if (node->infix && names_right)
                    return deriveColumnName(node->children.back());
                return deriveColumnName(node->children[1]);
            }
            /// A keyword or another function names by its last argument.
            return deriveColumnName(node->children.back());
        }
        default:
            return "x";
    }
}

namespace
{

/// The helper columns, aliases, and lambda parameters of the generated query are named with the prefix `__q`
/// (`__q1`, `__qrow`, `__qmatch`, ...). A q name cannot start with an underscore, but a column of a ClickHouse table,
/// of `.ch.sql`, or a column named by a symbol can. Such a column could be confused with a helper, so it is rejected:
/// every table that the q program works with comes through here.
void checkNoReservedNames(const NamesAndTypesList & columns)
{
    for (const auto & column : columns)
    {
        if (column.name.starts_with("__q"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The column '{}' cannot be used in the q dialect: the names starting with '__q' are reserved for the generated query",
                column.name);
    }
}

}

QCompiler::QCompiler(ContextPtr context_)
    : context(std::move(context_))
    , max_expanded_elements(context->getSettingsRef()[Setting::max_expanded_ast_elements])
    , max_list_depth(context->getSettingsRef()[Setting::max_parser_depth])
{
}

size_t QCompiler::functionNesting(const QFunctionPtr & function)
{
    if (auto it = function_nestings.find(function.get()); it != function_nestings.end())
        return it->second.second;

    /// The functions inside were counted when they were made, so this does not go deep.
    checkStackSize();
    size_t inside = 0;
    if (function->operand)
        inside = functionNesting(function->operand);
    for (const auto & slot : function->bound)
        if (slot && slot->function)
            inside = std::max(inside, functionNesting(slot->function));

    /// A function with nothing inside is not a link of a chain.
    if (inside)
        function_nestings.emplace(function.get(), std::make_pair(function, inside + 1));
    return inside + 1;
}

void QCompiler::checkListDepth(const QValue & value)
{
    if (!max_list_depth)
        return;
    if (value.depth > max_list_depth)
        throw Exception(ErrorCodes::TOO_DEEP_RECURSION,
            "A list in the q program is nested deeper than {} levels (the setting 'max_parser_depth')", max_list_depth);
    if (value.kind == QValueKind::Function && value.function && functionNesting(value.function) > max_list_depth)
        throw Exception(ErrorCodes::TOO_DEEP_RECURSION,
            "A function in the q program is made of more than {} functions one inside of another (the setting 'max_parser_depth')",
            max_list_depth);
}

void QCompiler::checkExpandedSize(const ASTPtr & ast)
{
    if (!max_expanded_elements || !ast || expanded_sizes.contains(ast.get()))
        return;

    /// The size of the AST as a tree: an element is counted once per every reference to it. The ASTs of the values
    /// that are already counted are not walked again, and the count stops at the limit.
    size_t size = 0;
    std::vector<const IAST *> pending{ast.get()};
    while (!pending.empty())
    {
        const IAST * node = pending.back();
        pending.pop_back();
        if (auto it = expanded_sizes.find(node); it != expanded_sizes.end())
        {
            size += it->second.second;
        }
        else
        {
            ++size;
            for (const auto & child : node->children)
                if (child)
                    pending.push_back(child.get());
        }
        if (size > max_expanded_elements)
            throwTooBigExpansion(max_expanded_elements);
    }
    expanded_sizes.emplace(ast.get(), std::pair(ast, size));
}

void QCompiler::markNotNull(const ASTPtr & ast)
{
    if (ast)
        not_null_asts.emplace(ast.get(), ast);
}

bool QCompiler::isNotNull(const ASTPtr & ast) const
{
    return ast && not_null_asts.contains(ast.get());
}

void QCompiler::checkExpandedSize(const QValue & value)
{
    checkExpandedSize(value.ast);
    if (value.table)
        checkExpandedSize(value.table->table_expression);
}

String QCompiler::newName()
{
    ++name_counter;
    return fmt::format("__q{}", name_counter);
}

String QCompiler::newLambdaParameter()
{
    ++name_counter;
    return fmt::format("__qx{}", name_counter);
}

QValue QCompiler::scalar(ASTPtr ast, size_t depth)
{
    QValue value;
    value.kind = QValueKind::Scalar;
    value.ast = std::move(ast);
    value.depth = depth;
    return value;
}

QValue QCompiler::makeTable(ASTPtr select_query, Names keys, const QTypes & qtypes)
{
    /// The query is analyzed for its structure right here, so it is checked first.
    checkExpandedSize(select_query);
    auto header = InterpreterSelectQueryAnalyzer::getSampleBlock(select_query, context);
    auto table = std::make_shared<QTable>();
    table->table_expression = makeSubqueryTableExpression(select_query);
    table->columns = header->getNamesAndTypesList();
    checkNoReservedNames(table->columns);
    table->keys = std::move(keys);
    table->qtypes = untoldQTypes(table->columns, qtypes);

    QValue value;
    value.kind = QValueKind::Table;
    value.table = std::move(table);
    return value;
}

QValue QCompiler::withQTypes(const QValue & table, const QTypes & qtypes)
{
    QTypes merged = table.table->qtypes;
    for (const auto & [name, type] : untoldQTypes(table.table->columns, qtypes))
        merged.emplace(name, type);
    if (merged == table.table->qtypes)
        return table;

    auto copy = std::make_shared<QTable>(*table.table);
    copy->qtypes = std::move(merged);
    QValue result = table;
    result.table = std::move(copy);
    return result;
}

QValue QCompiler::tableFromSelect(ASTPtr select_query, Names keys)
{
    return makeTable(std::move(select_query), std::move(keys));
}

ASTPtr QCompiler::selectAll(const QTable & table)
{
    QSelectBuilder builder;
    builder.from = table.table_expression;
    for (const auto & column : table.columns)
        builder.select.push_back(makeIdentifier(column.name));
    return builder.build();
}

ASTPtr QCompiler::collectColumn(ASTPtr column)
{
    /// A tuple is never a `NULL`, so every row gets into the array, and the values are taken out of the tuples.
    String item = newLambdaParameter();
    return makeASTFunction("arrayMap",
        makeLambda({item}, makeASTFunction("tupleElement", makeIdentifier(item), makeLiteral(Field(static_cast<UInt64>(1))))),
        makeASTFunction("groupArray", makeASTFunction("tuple", std::move(column))));
}

ASTPtr QCompiler::pickFromColumn(const String & aggregate, ASTPtr column, ASTPtr by)
{
    ASTPtr wrapped = makeASTFunction("tuple", std::move(column));
    ASTPtr picked = by ? makeASTFunction(aggregate, std::move(wrapped), std::move(by)) : makeASTFunction(aggregate, std::move(wrapped));
    return makeASTFunction("tupleElement", std::move(picked), makeLiteral(Field(static_cast<UInt64>(1))));
}

ASTPtr QCompiler::missingItem(const QValue & list)
{
    if (list.qtype == QType::Symbol || list.is_string)
        return makeLiteral(Field(String()));
    return makeLiteral(Field());
}

QValue QCompiler::toScalar(const QValue & value, size_t offset)
{
    if (value.kind == QValueKind::Scalar || value.kind == QValueKind::Column)
        return value;
    if (value.kind == QValueKind::Table)
    {
        if (value.table->columns.size() != 1)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "A table with more than one column cannot be used as a list");
        const auto & column = value.table->columns.front();
        /// `groupArray` takes the rows in any order when the query runs in several threads, so the rows are numbered
        /// and the list is sorted by their numbers. The pairs of a number and a value are never `NULL`, and the numbers
        /// are distinct, so the values are not compared.
        QSelectBuilder numbered;
        numbered.from = value.table->table_expression;
        numbered.select.push_back(makeIdentifier(column.name));
        numbered.select.push_back(withAlias(makeASTFunction("rowNumberInAllBlocks"), "__qrow"));
        String item = newLambdaParameter();
        QSelectBuilder builder;
        builder.from = makeSubqueryTableExpression(numbered.build());
        builder.select.push_back(makeASTFunction("arrayMap",
            makeLambda({item}, makeASTFunction("tupleElement", makeIdentifier(item), makeLiteral(Field(static_cast<UInt64>(2))))),
            makeASTFunction("arraySort", makeASTFunction("groupArray", makeASTFunction("tuple", makeIdentifier("__qrow"), makeIdentifier(column.name))))));
        bool is_string = false;
        size_t depth = arrayDepth(column.type, is_string);
        QValue result = scalar(make_intrusive<ASTSubquery>(builder.build()), depth + 1);
        result.qtype = columnValue(column, value.table->qtypes).qtype;
        result.is_string = is_string && result.qtype != QType::Symbol;
        return result;
    }
    throwQError(ErrorCodes::TYPE_MISMATCH, offset, "A function cannot be used as a value here");
}

ASTPtr QCompiler::windowize(const ASTPtr & ast, const ASTs & partition, QScope * scope)
{
    /// Without a scope there is no number of the row, and the caller keeps the order of the rows itself.
    ASTPtr result = cloneForQuery(ast);
    windowizeImpl(result, partition, scope != nullptr);
    if (scope)
        scope->uses_row_number = true;
    return result;
}

QValue QCompiler::broadcast(const QValue & value, QScope * scope)
{
    if (value.kind != QValueKind::Scalar || !value.aggregated)
        return value;
    if (!scope)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Aggregates are supported only in q-sql templates");
    QValue result = value;
    result.kind = QValueKind::Column;
    result.aggregated = false;
    result.windowed = true;
    result.ast = windowize(value.ast, scope->partition, scope);
    return result;
}

ASTPtr QCompiler::makeWindowFunction(const String & function, ASTs args, QScope * scope, std::optional<UInt64> preceding, UInt64 following)
{
    if (!scope)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Uniform functions over columns are supported only in q-sql templates");
    scope->uses_row_number = true;

    /// The argument is computed only for the rows of `row_filter`, as for an aggregate (see `columnForAggregation`): the
    /// other rows are in another partition, and their results are not used, so `update y:sums 1 div x from t where x>0`
    /// does not divide by zero.
    if (scope->row_filter && !args.empty())
        args[0] = makeASTFunction("if", cloneForQuery(scope->row_filter), args[0], makeLiteral(Field()));

    auto call = make_intrusive<ASTFunction>();
    call->name = function;
    call->arguments = makeExpressionList(std::move(args));
    call->children.push_back(call->arguments);

    auto definition = make_intrusive<ASTWindowDefinition>();
    if (!scope->partition.empty())
    {
        ASTs keys;
        for (const auto & key : scope->partition)
            keys.push_back(cloneForQuery(key));
        definition->partition_by = makeExpressionList(std::move(keys));
        definition->children.push_back(definition->partition_by);
    }

    auto order = make_intrusive<ASTOrderByElement>();
    order->direction = 1;
    order->nulls_direction = 1;
    order->children.push_back(makeIdentifier("__qrow"));
    definition->order_by = makeExpressionList({order});
    definition->children.push_back(definition->order_by);

    definition->frame_is_default = false;
    definition->frame_type = WindowFrameType::ROWS;
    if (preceding)
    {
        if (*preceding == 0)
            definition->frame_begin_type = WindowFrameBoundaryType::Current;
        else
        {
            definition->frame_begin_type = WindowFrameBoundaryType::Offset;
            definition->frame_begin_offset = makeLiteral(Field(*preceding));
            definition->children.push_back(definition->frame_begin_offset);
        }
    }
    else
        definition->frame_begin_type = WindowFrameBoundaryType::Unbounded;
    definition->frame_begin_preceding = true;

    if (following == 0)
        definition->frame_end_type = WindowFrameBoundaryType::Current;
    else
    {
        definition->frame_end_type = WindowFrameBoundaryType::Offset;
        definition->frame_end_offset = makeLiteral(Field(following));
        definition->children.push_back(definition->frame_end_offset);
    }
    definition->frame_end_preceding = false;

    call->setIsWindowFunction(true);
    call->window_definition = definition;
    call->children.push_back(definition);
    return call;
}

ASTPtr QCompiler::columnForAggregation(const QValue & column, QScope * scope)
{
    if (!column.windowed)
    {
        /// A `NULL` for the other rows, which the aggregate skips; and the short-circuit evaluation of `if` does not
        /// compute the argument for them.
        if (scope && scope->row_filter)
            return makeASTFunction("if", cloneForQuery(scope->row_filter), column.ast, makeLiteral(Field()));
        return column.ast;
    }
    if (!scope || !scope->pre_aggregation)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Aggregating a uniform function is not supported here");
    String name = newName();
    scope->pre_aggregation->emplace_back(column.ast, name);
    return makeIdentifier(name);
}

QValue QCompiler::atomic(const String & q_name, QValues args, const std::function<ASTPtr(const ASTs &)> & make, QScope * scope)
{
    bool has_column = false;
    for (const auto & arg : args)
    {
        if (arg.kind == QValueKind::Table || arg.kind == QValueKind::Function || arg.kind == QValueKind::Dictionary)
            throw Exception(ErrorCodes::TYPE_MISMATCH, "Invalid argument of '{}' in the q program: a table, a function, or a dictionary", q_name);
        has_column |= arg.kind == QValueKind::Column;
    }

    if (has_column)
    {
        for (auto & arg : args)
        {
            if (arg.kind == QValueKind::Scalar && arg.aggregated)
                arg = broadcast(arg, scope);
            else if (arg.kind == QValueKind::Scalar && arg.depth > 0)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "A list cannot be combined with a column in '{}' in the q program (use 'each' or 'in')", q_name);
        }
    }

    QValue result;
    result.kind = has_column ? QValueKind::Column : QValueKind::Scalar;
    for (const auto & arg : args)
    {
        result.aggregated |= arg.aggregated;
        result.windowed |= arg.windowed;
        result.depth = std::max(result.depth, arg.depth);
    }

    /// Recursively maps the function over the atoms of the lists, broadcasting the atoms.
    std::function<ASTPtr(ASTs, std::vector<size_t>)> map = [&](ASTs asts, std::vector<size_t> depths) -> ASTPtr
    {
        /// One call for every level of the lists: see `checkListDepth`.
        checkStackSize();

        bool any_list = false;
        for (size_t depth : depths)
            any_list |= depth > 0;
        if (!any_list)
            return make(asts);

        Names params;
        ASTs mapped;
        for (size_t i = 0; i < asts.size(); ++i)
        {
            if (depths[i] > 0)
            {
                String param = newLambdaParameter();
                params.push_back(param);
                mapped.push_back(asts[i]);
                asts[i] = makeIdentifier(param);
                --depths[i];
            }
        }
        ASTPtr body = map(asts, depths);
        auto call = makeASTFunction("arrayMap", makeLambda(params, body));
        for (auto & array : mapped)
            call->arguments->children.push_back(array);
        return call;
    };

    ASTs asts;
    std::vector<size_t> depths;
    for (const auto & arg : args)
    {
        asts.push_back(arg.ast);
        depths.push_back(arg.depth);
    }
    result.ast = map(asts, depths);
    return result;
}

std::optional<QValue> QCompiler::resolveTable(const String & name)
{
    String database;
    String table = name;
    if (size_t dot = name.find('.'); dot != String::npos && dot > 0)
    {
        database = name.substr(0, dot);
        table = name.substr(dot + 1);
    }

    StorageID id = context->tryResolveStorageID(StorageID(database, table));
    if (!id)
        return std::nullopt;
    if (!DatabaseCatalog::instance().isTableExist(id, context))
        return std::nullopt;

    /// A temporary table is referred to by its name alone, as it is written in the program: its storage lives in the
    /// internal database of the temporary tables under a generated name, which a query is not allowed to use directly.
    /// The generated query resolves the name within the session again, as a query in SQL does.
    bool temporary = database.empty() && id.database_name == DatabaseCatalog::TEMPORARY_DATABASE;
    auto table_expression = temporary ? makeTableIdentifierExpression(String(), table)
                                      : makeTableIdentifierExpression(id.database_name, id.table_name);

    /// The structure is taken from the metadata of the table rather than from analyzing `SELECT * FROM t`,
    /// which would require the `SELECT` grant on every column, even if the q program uses only some of them
    /// (or none, like `cols t`). The columns are those that the user is allowed to see, as in `system.columns`.
    /// The generated query is checked for access as usual when it is executed.
    StoragePtr storage = DatabaseCatalog::instance().getTable(id, context);
    auto metadata = storage->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ false);
    /// All the columns that a query can select: the `MATERIALIZED` and `ALIAS` ones as well, which `SELECT *` leaves out.
    NamesAndTypesList columns = metadata->getColumns().get(GetColumnsOptions(GetColumnsOptions::AllPhysicalAndAliases));
    if (id.hasDatabase() && id.database_name != DatabaseCatalog::TEMPORARY_DATABASE)
    {
        auto access = context->getAccess();
        if (!access->isGranted(AccessType::SHOW_COLUMNS, id.database_name, id.table_name))
        {
            std::erase_if(columns, [&](const NameAndTypePair & column)
            {
                return !access->isGranted(AccessType::SHOW_COLUMNS, id.database_name, id.table_name, column.name);
            });
            /// Nothing of the table is visible to the user: report it as the lack of the grant.
            if (columns.empty())
                context->checkAccess(AccessType::SELECT, id);
        }
    }

    /// An `Alias` table has the metadata of its target, so its columns are also seen through the grants on every table
    /// that the alias resolves through, as in `system.columns`: a grant on the alias alone does not show them.
    if (const auto * alias = storage->as<StorageAlias>())
    {
        NameSet granted = alias->filterColumnsGrantedThroughChain(context, AccessType::SHOW_COLUMNS, columns.getNames());
        std::erase_if(columns, [&](const NameAndTypePair & column) { return !granted.contains(column.name); });
        if (columns.empty())
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Not enough privileges to see the columns of the table {} through the tables that it is an alias of", id.getNameForLogs());
    }
    checkNoReservedNames(columns);

    /// `SELECT *` does not return the `MATERIALIZED` and `ALIAS` columns, and the query layers that are put between
    /// a table and the result use it (to number the rows, to add a column). So a table with such columns is read
    /// through a subquery that names its columns: for the layers they are the columns of that subquery, like any other.
    /// The columns that the program does not use are not read, so they need no grant, as before.
    NameSet ordinary_columns;
    for (const auto & column : metadata->getColumns().getOrdinary())
        ordinary_columns.insert(column.name);
    bool has_computed_columns = std::any_of(columns.begin(), columns.end(),
        [&](const NameAndTypePair & column) { return !ordinary_columns.contains(column.name); });
    if (has_computed_columns)
    {
        QSelectBuilder named;
        named.from = table_expression;
        for (const auto & column : columns)
            named.select.push_back(makeIdentifier(column.name));
        table_expression = makeSubqueryTableExpression(named.build());
    }

    auto result_table = std::make_shared<QTable>();
    result_table->table_expression = table_expression;
    result_table->columns = std::move(columns);

    QValue value;
    value.kind = QValueKind::Table;
    value.table = std::move(result_table);
    return value;
}

QValue QCompiler::compileLiteral(const QNode & node)
{
    if (node.type == QType::Char)
    {
        QValue value = scalar(makeLiteral(node.atoms.front().value));
        value.is_string = true;
        value.qtype = QType::Char;
        markNotNull(value.ast);
        return value;
    }

    QValue value;
    value.qtype = node.type;
    if (!node.is_list)
    {
        value = scalar(atomToAST(node.type, node.atoms.front(), node.offset));
        value.qtype = node.type;
        /// A null symbol is an empty string, not a `NULL`.
        if (!node.atoms.front().is_null || node.type == QType::Symbol)
            markNotNull(value.ast);
        return value;
    }

    /// An empty typed list, like `0#0x` or `\`int$()`, keeps its type: `Array(Nothing)` is not taken by `sum`.
    if (node.atoms.empty() && node.type != QType::Mixed)
    {
        value = scalar(makeASTFunction("CAST", makeASTFunction("array"),
            makeLiteral(Field(fmt::format("Array({})", qTypeToClickHouseType(node.type))))), 1);
        value.qtype = node.type;
        return value;
    }

    ASTs items;
    for (const auto & atom : node.atoms)
        items.push_back(atomToAST(node.type, atom, node.offset));
    auto array = make_intrusive<ASTFunction>();
    array->name = "array";
    array->arguments = makeExpressionList(std::move(items));
    array->children.push_back(array->arguments);
    value = scalar(array, 1);
    value.qtype = node.type;
    return value;
}

QValue QCompiler::compileName(const QNodePtr & node, QEnvironment & env, QScope * scope, bool function_position)
{
    const String & name = node->name;

    auto lookup_env = [&]() -> const QValue *
    {
        if (auto it = env.names.find(name); it != env.names.end())
            return &it->second;
        if (env.globals)
            if (auto it = env.globals->names.find(name); it != env.globals->names.end())
                return &it->second;
        return nullptr;
    };

    auto lookup_column = [&]() -> std::optional<QValue>
    {
        if (!scope)
            return std::nullopt;
        for (const auto & column : scope->columns)
        {
            if (column.name == name)
            {
                QValue value = columnValue(column, scope->qtypes);
                if (value.depth == 0 && !removeLowCardinality(column.type)->isNullable())
                    markNotNull(value.ast);
                return value;
            }
        }
        if (name == "i" && !scope->columns.empty())
        {
            QValue value;
            value.kind = QValueKind::Column;
            value.ast = makeIdentifier("__qrow");
            value.qtype = QType::Long;
            scope->uses_row_number = true;
            return value;
        }
        return std::nullopt;
    };

    auto builtin = [&]() -> std::optional<QValue>
    {
        if (!isBuiltin(name))
            return std::nullopt;
        auto function = std::make_shared<QFunction>();
        function->builtin = name;
        QValue value;
        value.kind = QValueKind::Function;
        value.function = std::move(function);
        return value;
    };

    if (function_position)
    {
        if (const auto * value = lookup_env())
            return *value;
        if (auto value = builtin())
            return *value;
        if (auto value = lookup_column())
            return *value;
    }
    else
    {
        if (auto value = lookup_column())
            return *value;
        if (const auto * value = lookup_env())
            return *value;
        if (auto value = builtin())
            return *value;
    }

    /// System values.
    if (name == ".z.d" || name == ".z.D")
    {
        QValue value = scalar(makeASTFunction("toDate32", makeASTFunction("today")));
        value.setDeterminedQType(QType::Date);
        return value;
    }
    if (name == ".z.p" || name == ".z.P")
    {
        QValue value = scalar(makeASTFunction("now64", makeLiteral(Field(static_cast<UInt64>(9)))));
        value.setDeterminedQType(QType::Timestamp);
        return value;
    }
    if (name == ".z.t" || name == ".z.T")
    {
        QValue value = scalar(makeASTFunction("toTime64", makeASTFunction("now64", makeLiteral(Field(static_cast<UInt64>(3)))), makeLiteral(Field(static_cast<UInt64>(3)))));
        value.setDeterminedQType(QType::Time);
        return value;
    }

    /// Dotted names: a temporal accessor of a column (`time.hh`), a column of a table (`t.price`), or a table in a database.
    if (size_t dot = name.rfind('.'); dot != String::npos && dot > 0)
    {
        String prefix = name.substr(0, dot);
        String suffix = name.substr(dot + 1);

        if (scope)
        {
            for (const auto & column : scope->columns)
            {
                if (column.name == prefix)
                {
                    QValues args{columnValue(column, scope->qtypes)};
                    return callBuiltin("." + suffix, std::move(args), env, scope, node->offset);
                }
            }
        }

        auto prefix_node = std::make_shared<QNode>(QNodeKind::Name, node->offset);
        prefix_node->name = prefix;
        std::optional<QValue> prefix_value;
        if (env.names.contains(prefix) || (env.globals && env.globals->names.contains(prefix)))
            prefix_value = compileName(prefix_node, env, scope, false);
        if (prefix_value && prefix_value->kind == QValueKind::Table)
        {
            for (const auto & column : prefix_value->table->columns)
            {
                if (column.name == suffix)
                {
                    QSelectBuilder builder;
                    builder.from = prefix_value->table->table_expression;
                    builder.select.push_back(makeIdentifier(suffix));
                    return toScalar(makeTable(builder.build(), {}, prefix_value->table->qtypes), node->offset);
                }
            }
        }
    }

    if (auto table = resolveTable(name))
        return *table;

    throwQError(ErrorCodes::UNKNOWN_IDENTIFIER, node->offset, fmt::format("Unknown name '{}'", name));
}

/// A general list of numbers of different types, like `(1;2.5)`, is an array of ClickHouse of the promoted type, as of
/// arithmetic: a float, else a real, else a long, else an int. A fold over it widens its accumulator to that type:
/// `{x+y}/[0;(1;2.5)]` is 3.5. Nothing for the items of one type or of other kinds than numbers.
static std::optional<QType> promotedNumberType(const std::vector<std::pair<std::optional<QType>, bool>> & items)
{
    auto is_number = [](const std::pair<std::optional<QType>, bool> & item)
    {
        const auto & [qtype, is_string] = item;
        return !is_string && qtype && (*qtype == QType::Boolean || *qtype == QType::Byte || *qtype == QType::Short
            || *qtype == QType::Int || *qtype == QType::Long || *qtype == QType::Real || *qtype == QType::Float);
    };
    if (items.empty() || !std::all_of(items.begin(), items.end(), is_number))
        return std::nullopt;
    if (std::all_of(items.begin(), items.end(), [&](const auto & item) { return item.first == items.front().first; }))
        return std::nullopt;
    auto has = [&](QType type) { return std::any_of(items.begin(), items.end(), [&](const auto & item) { return item.first == type; }); };
    if (has(QType::Float))
        return QType::Float;
    if (has(QType::Real))
        return QType::Real;
    if (has(QType::Long))
        return QType::Long;
    return QType::Int;
}

QValue QCompiler::compileList(const QNodePtr & node, QEnvironment & env, QScope * scope)
{
    if (node->children.empty())
        return scalar(makeASTFunction("array"), 1);

    /// The items are evaluated from the last one to the first one, as everything in q:
    /// `x:10; (x+5; x:20; x-5)` is `25 20 5`.
    QValues items(node->children.size());
    for (size_t i = node->children.size(); i > 0; --i)
        items[i - 1] = toScalar(compile(node->children[i - 1], env, scope), node->children[i - 1]->offset);

    bool has_column = false;
    size_t depth = 0;
    bool all_strings = true;
    for (auto & item : items)
    {
        if (item.kind == QValueKind::Function || item.kind == QValueKind::Dictionary || item.kind == QValueKind::Table)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, node->offset, "General lists of functions or tables are not supported");
        has_column |= item.kind == QValueKind::Column;
        depth = std::max(depth, item.depth);
        /// The items are strings, or lists of strings, like `(("abc";"de");("f";"gh"))`.
        all_strings &= item.is_string;
    }

    /// A list of columns, like `(a;b)`, is a column of arrays (q would have a list of the columns).
    QValue result;
    result.kind = has_column ? QValueKind::Column : QValueKind::Scalar;
    auto array = make_intrusive<ASTFunction>();
    array->name = "array";
    array->arguments = make_intrusive<ASTExpressionList>();
    array->children.push_back(array->arguments);
    for (auto & item : items)
    {
        if (has_column && item.kind == QValueKind::Scalar && item.aggregated)
            item = broadcast(item, scope);
        if (item.depth != depth)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, node->offset, "General lists of items of different depths are not supported");
        result.aggregated |= item.aggregated;
        result.windowed |= item.windowed;
        array->arguments->children.push_back(item.ast);
    }
    result.ast = array;
    result.depth = depth + 1;
    result.qtype = items.front().qtype;
    result.qtype_is_exact = std::all_of(items.begin(), items.end(),
        [&](const QValue & item) { return item.qtype_is_exact && item.qtype == items.front().qtype; });
    /// A general list of numbers of different types has the promoted type (see `promotedNumberType`). Its q type is not
    /// exact: in q it is a general list.
    std::vector<std::pair<std::optional<QType>, bool>> item_types;
    for (const auto & item : items)
        item_types.emplace_back(item.qtype, item.is_string);
    if (auto promoted = promotedNumberType(item_types))
        result.qtype = promoted;
    /// A list of strings, like `("abc";"de")`: its items are strings, so `count` of an item is its length.
    result.is_string = all_strings;
    return result;
}

QValue QCompiler::compileTableLiteral(const QNode & node, QEnvironment & env, QScope * scope)
{
    std::vector<const QColumn *> columns;
    for (const auto * list : {&node.key_columns, &node.columns})
        for (const auto & column : *list)
            columns.push_back(&column);

    /// The columns are evaluated from the last one to the first one, as the items of a general list:
    /// `a:0; ([] x:enlist a; y:enlist (a:1))` has `x` = 1.
    Names names(columns.size());
    std::vector<QValue> values(columns.size());
    for (size_t i = columns.size(); i > 0; --i)
    {
        const auto & column = *columns[i - 1];
        QValue value = toScalar(compile(column.expression, env, scope), column.expression->offset);
        if (value.kind != QValueKind::Scalar || value.aggregated)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, column.expression->offset, "The columns of a table literal must be lists or atoms");
        names[i - 1] = column.name.empty() ? deriveColumnName(column.expression) : column.name;
        values[i - 1] = std::move(value);
    }
    makeNamesUnique(names);

    QSelectBuilder inner;
    QSelectBuilder outer;
    for (size_t i = 0; i < names.size(); ++i)
    {
        inner.select.push_back(withAlias(values[i].ast, names[i]));
        outer.select.push_back(makeIdentifier(names[i]));
        /// A list becomes the rows of the column, including a list of strings (a string itself is an atom, without a depth).
        if (values[i].depth > 0)
            outer.array_join.push_back(makeIdentifier(names[i]));
    }

    Names keys;
    for (size_t i = 0; i < node.key_columns.size(); ++i)
        keys.push_back(names[i]);

    QTypes qtypes;
    for (size_t i = 0; i < names.size(); ++i)
        if (values[i].qtype)
            qtypes[names[i]] = *values[i].qtype;

    if (outer.array_join.empty())
        return makeTable(inner.build(), keys, qtypes);

    outer.from = makeSubqueryTableExpression(inner.build());
    return makeTable(outer.build(), keys, qtypes);
}

QValue QCompiler::compileLambdaCall(const QNode & lambda, QValues args, QEnvironment & env, QScope * scope)
{
    if (inline_depth >= max_inline_depth)
        throwQError(ErrorCodes::TOO_DEEP_RECURSION, lambda.offset, "Too deep nesting of function calls (recursion is not supported in the q dialect)");
    ++inline_depth;
    SCOPE_EXIT({ --inline_depth; });

    /// The source text of the function is not in the message: it can have the secrets of an embedded query,
    /// and the message goes to the logs and to `system.query_log`, where only the text of the query is masked.
    /// The position in the program shows which function it is.
    if (args.size() > lambda.params.size())
        throwQError(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, lambda.offset,
            fmt::format("The function takes {} arguments, but {} are given", lambda.params.size(), args.size()));

    QEnvironment locals;
    locals.globals = env.globals ? env.globals : &env;
    for (size_t i = 0; i < args.size(); ++i)
        locals.names[lambda.params[i]] = std::move(args[i]);

    /// The body of a function sees its parameters and the globals, but not the columns of the table.
    std::optional<QScope> body_scope;
    if (scope)
    {
        body_scope.emplace(*scope);
        body_scope->columns.clear();
        body_scope->qtypes.clear();
    }

    std::optional<QValue> result;
    for (const auto & statement : lambda.children)
    {
        if (!statement)
            continue;
        result = compile(statement, locals, body_scope ? &*body_scope : nullptr);
        /// An explicit return, `:x`, ends the function: the statements after it are not evaluated.
        bool explicit_return = statement->kind == QNodeKind::Apply && statement->children.size() == 2 && statement->children[0]
            && statement->children[0]->kind == QNodeKind::Verb && statement->children[0]->name == ":";
        if (explicit_return)
            break;
    }

    if (scope)
        scope->uses_row_number |= body_scope->uses_row_number;

    if (!result)
        throwQError(ErrorCodes::NOT_IMPLEMENTED, lambda.offset, "Functions without a result are not supported");
    return *result;
}

QValue QCompiler::apply(const QFunctionPtr & function, QValues args, QEnvironment & env, QScope * scope, size_t offset)
{
    /// A function is applied not only where the program says so, but also by the adverbs and by other functions.
    checkStackSize();
    QValue result = applyFunction(function, std::move(args), env, scope, offset);
    checkExpandedSize(result);
    checkListDepth(result);
    return result;
}

QValue QCompiler::applyFunction(const QFunctionPtr & function, QValues args, QEnvironment & env, QScope * scope, size_t offset)
{
    /// Fill the elided arguments of a projection.
    if (!function->bound.empty())
    {
        QValues merged;
        size_t next = 0;
        for (const auto & bound : function->bound)
        {
            if (bound)
                merged.push_back(*bound);
            else if (next < args.size())
            {
                merged.push_back(args[next]);     /// A copy: the arguments are used again below if a slot remains empty.
                ++next;
            }
            else
            {
                /// Not all the slots are filled, like in `g:f[1]; h:g[2]`: the result is a projection again.
                auto projection = std::make_shared<QFunction>(*function);
                size_t bound_index = 0;
                for (auto & slot : projection->bound)
                {
                    if (!slot && bound_index < args.size())
                    {
                        slot = args[bound_index];
                        ++bound_index;
                    }
                }
                QValue value;
                value.kind = QValueKind::Function;
                value.function = std::move(projection);
                return value;
            }
        }
        for (; next < args.size(); ++next)
            merged.push_back(std::move(args[next]));
        auto unbound = std::make_shared<QFunction>(*function);
        unbound->bound.clear();
        return apply(unbound, std::move(merged), env, scope, offset);
    }

    size_t arity = 0;
    if (function->lambda)
        arity = function->lambda->params.size();
    else if (!function->builtin.empty())
        arity = builtinArity(function->builtin);

    if (arity && args.size() < arity && !(function->lambda && args.empty()))
    {
        auto projection = std::make_shared<QFunction>(*function);
        for (auto & arg : args)
            projection->bound.emplace_back(std::move(arg));
        while (projection->bound.size() < arity)
            projection->bound.emplace_back(std::nullopt);
        QValue value;
        value.kind = QValueKind::Function;
        value.function = std::move(projection);
        return value;
    }

    if (function->lambda)
        return compileLambdaCall(*function->lambda, std::move(args), env, scope);
    if (!function->adverb.empty())
        return applyDerived(*function, std::move(args), env, scope, offset);
    return callBuiltin(function->builtin, std::move(args), env, scope, offset);
}

QValue QCompiler::applyValue(const QValue & target, QValues args, QEnvironment & env, QScope * scope, size_t offset)
{
    if (target.kind == QValueKind::Function)
        return apply(target.function, std::move(args), env, scope, offset);

    if (args.size() != 1)
        throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "Indexing at depth is not supported");

    QValue index = toScalar(args[0], offset);

    if (target.kind == QValueKind::Table)
    {
        /// t`c or t[`c]: the column of a table, as a list.
        if (index.qtype == QType::Symbol && index.depth == 0)
        {
            const auto * literal = index.ast->as<ASTLiteral>();
            if (!literal)
                throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "The column of a table must be a symbol literal");
            String column = literal->value.safeGet<String>();
            QSelectBuilder builder;
            builder.from = target.table->table_expression;
            builder.select.push_back(makeIdentifier(column));
            return toScalar(makeTable(builder.build(), {}, target.table->qtypes), offset);
        }
        throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "Indexing a table by row is not supported");
    }

    if (target.kind == QValueKind::Dictionary)
    {
        QValue keys = target.dictionary->first;
        QValue values = target.dictionary->second;
        /// The keys and the values are captured in the lookup, not passed to `atomic`, so their aggregates are taken
        /// into account here: they are broadcast for an index that is a column, and they make the result aggregated
        /// otherwise, like `(1 2!(sum x;sum x)) 1`.
        const bool index_is_column = index.kind == QValueKind::Column;
        if (index_is_column)
        {
            if (keys.kind == QValueKind::Scalar && keys.aggregated)
                keys = broadcast(keys, scope);
            if (values.kind == QValueKind::Scalar && values.aggregated)
                values = broadcast(values, scope);
        }
        QValue result = atomic("@", {index},
            [&](const ASTs & asts) -> ASTPtr
            {
                /// A key that is not in the dictionary gives a null, not the default value of `arrayElement`.
                /// A value that is a list cannot be a null of ClickHouse, so it is empty then.
                ASTPtr position = makeASTFunction("indexOf", keys.ast, asts[0]);
                /// The null of a symbol is an empty string, not a `NULL`, and so is the empty string of a list of strings.
                ASTPtr element = makeASTFunction("arrayElement", values.ast, position);
                if (values.depth > 1)
                    return element;
                return makeASTFunction("if", makeASTFunction("equals", position, makeLiteral(Field(static_cast<UInt64>(0)))),
                    missingItem(values), element);
            },
            scope);
        if (index_is_column)
            result.windowed |= keys.windowed || values.windowed;
        else
            result.aggregated |= keys.aggregated || values.aggregated;
        result.depth += values.depth - 1;
        result.is_string = values.is_string;
        result.qtype = values.qtype;
        /// A value of a dictionary keeps the exactness of the q type of the values: `(1 2!1 2h) 1` is a short, so
        /// `((1 2!1 2h) 1)~1` is false. The values taken from a column are not exact (see `QValue::qtype_is_exact`).
        result.qtype_is_exact = values.kind != QValueKind::Column && values.qtype_is_exact && result.qtype.has_value();
        return result;
    }

    if (target.kind == QValueKind::Scalar && target.is_string && target.depth == 0)
    {
        QValue string = target;
        /// The string is captured in the lookup, not passed to `atomic`: an aggregated string is broadcast for an index
        /// that is a column, and it makes the result aggregated otherwise, like `(string sum x) 0`.
        if (index.kind == QValueKind::Column && string.aggregated)
            string = broadcast(string, scope);
        QValue result = atomic("@", {index},
            [&](const ASTs & asts)
            {
                /// An index that is out of the bounds of the string, a negative one included, gives the missing character,
                /// an empty string; `substring` would count a negative index from the end.
                ASTPtr in_bounds = makeASTFunction("and",
                    makeASTFunction("greaterOrEquals", asts[0], makeLiteral(Field(static_cast<UInt64>(0)))),
                    makeASTFunction("less", asts[0], makeASTFunction("length", string.ast)));
                ASTPtr character = makeASTFunction("substring", string.ast,
                    makeASTFunction("plus", asts[0], makeLiteral(Field(static_cast<UInt64>(1)))), makeLiteral(Field(static_cast<UInt64>(1))));
                return makeASTFunction("if", in_bounds, character, makeLiteral(Field(String())));
            },
            scope);
        if (result.kind == QValueKind::Column)
            result.windowed |= string.windowed;
        else
            result.aggregated |= string.aggregated;
        result.is_string = true;
        /// An item of a string is a character, exactly when the string is exact (an item of a column is not).
        result.qtype = QType::Char;
        result.qtype_is_exact = result.kind != QValueKind::Column && string.qtype == QType::Char && string.qtype_is_exact;
        return result;
    }

    /// A column is the list of its values, so its index is the index of a row: `exec s[0] from ([] s:(1 2 3;4 5 6))` is
    /// `1 2 3`, not the first item of each row (that is `exec {x[0]} each s`). It is collected into the list of the partition.
    if (target.kind == QValueKind::Column)
    {
        if (!scope)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "Indexing a column is supported only in q-sql templates");
        QValue list = scalar(collectColumn(columnForAggregation(target, scope)), target.depth + 1);
        list.aggregated = true;
        list.qtype = target.qtype;
        list.is_string = target.is_string;
        return applyValue(list, {index}, env, scope, offset);
    }

    if (target.kind == QValueKind::Scalar && target.depth > 0)
    {
        QValue list = target;
        /// The list is captured in the lookup, not passed to `atomic`: an aggregated list is broadcast for an index
        /// that is a column.
        if (index.kind == QValueKind::Column && list.aggregated)
            list = broadcast(list, scope);
        QValue result = atomic("@", {index},
            [&](const ASTs & asts) -> ASTPtr
            {
                /// An index that is out of the bounds of the list, a negative one included, gives a null; `arrayElement`
                /// would count a negative index from the end and give the default value for the others.
                /// An item that is a list cannot be a null of ClickHouse, so it is empty then.
                ASTPtr in_bounds = makeASTFunction("and",
                    makeASTFunction("greaterOrEquals", asts[0], makeLiteral(Field(static_cast<UInt64>(0)))),
                    makeASTFunction("less", asts[0], makeASTFunction("length", list.ast)));
                ASTPtr position = makeASTFunction("plus", asts[0], makeLiteral(Field(static_cast<UInt64>(1))));
                if (list.depth > 1)
                    return makeASTFunction("arrayElement", list.ast,
                        makeASTFunction("if", in_bounds, position, makeLiteral(Field(static_cast<UInt64>(0)))));
                return makeASTFunction("if", in_bounds, makeASTFunction("arrayElement", list.ast, position), missingItem(list));
            },
            scope);
        /// The captured list makes a column result windowed when it is broadcast (the column of `x[i]` is a window of the
        /// collected column), so that an aggregate or a uniform function of it computes it before: `sum x[i]`, `sums x[i]`.
        if (result.kind == QValueKind::Column)
            result.windowed |= list.windowed;
        else
            result.aggregated |= list.aggregated;
        result.depth += target.depth - 1;
        result.is_string = target.is_string;
        result.qtype = target.qtype;
        /// An item of a list keeps the exactness of the list's q type: `((1 2h)[0])~1` is false.
        result.qtype_is_exact = target.qtype_is_exact && result.qtype.has_value();
        return result;
    }

    throwQError(ErrorCodes::TYPE_MISMATCH, offset, "The value cannot be applied or indexed");
}

QValue QCompiler::compileApply(const QNodePtr & node, QEnvironment & env, QScope * scope)
{
    const QNodePtr & function_node = node->children[0];

    /// `(agg; column) fby group`: an aggregate of a column by groups, as a column.
    if (function_node->kind == QNodeKind::Name && function_node->name == "fby" && node->children.size() == 3)
    {
        const QNodePtr & pair = node->children[1];
        if (!pair || pair->kind != QNodeKind::List || pair->children.size() != 2)
            throwQError(ErrorCodes::SYNTAX_ERROR, node->offset, "The left argument of 'fby' must be a pair (aggregate; column)");
        if (!scope)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, node->offset, "'fby' is supported only in q-sql templates");

        QValue group = compile(node->children[2], env, scope);
        QValue column = compile(pair->children[1], env, scope);
        QValue aggregate = compile(pair->children[0], env, scope);
        if (group.kind != QValueKind::Column)
            throwQError(ErrorCodes::TYPE_MISMATCH, node->offset, "The right argument of 'fby' must be a column");
        /// A group that is a uniform function, like `fby sums h`, is a window function, which cannot be in the partition of
        /// another window: it is computed before, like the argument of an aggregate (see `columnForAggregation`).
        if (group.windowed)
        {
            group.ast = columnForAggregation(group, scope);
            group.windowed = false;
        }

        /// The groups of `fby` are within the groups of the by phrase: the partition of the template stays, and the
        /// groups of `fby` divide it further. `update y:(sum;x) fby h by g from t` sums `x` by `h` within each `g`.
        QScope group_scope = *scope;
        for (auto & key : group_scope.partition)
            key = cloneForQuery(key);
        /// The rows that the where phrase excludes do not compute the groups, which they do not use: like the arguments
        /// of the aggregates (see `columnForAggregation`), they are in a partition of their own, and
        /// `update y:(sum;x) fby 1 div x from t where x>0` does not divide by zero.
        if (scope->row_filter)
        {
            group_scope.partition.push_back(makeASTFunction("if", cloneForQuery(scope->row_filter), group.ast, makeLiteral(Field())));
            group_scope.partition.push_back(cloneForQuery(scope->row_filter));
        }
        else
            group_scope.partition.push_back(group.ast);
        QValue folded = applyValue(aggregate, {column}, env, &group_scope, node->offset);
        scope->uses_row_number |= group_scope.uses_row_number;
        if (folded.kind != QValueKind::Scalar || !folded.aggregated)
            throwQError(ErrorCodes::TYPE_MISMATCH, node->offset, "The function of 'fby' must be an aggregate");
        QValue result = broadcast(folded, &group_scope);
        scope->uses_row_number = true;
        return result;
    }

    /// `x within (low; high)`: the bounds are compiled separately, as they can be columns.
    if (function_node->kind == QNodeKind::Name && function_node->name == "within" && node->children.size() == 3
        && node->children[2] && node->children[2]->kind == QNodeKind::List && node->children[2]->children.size() == 2)
    {
        QValue high = compile(node->children[2]->children[1], env, scope);
        QValue low = compile(node->children[2]->children[0], env, scope);
        QValue value = compile(node->children[1], env, scope);
        /// The bounds are compared by the rules of q: a null is in the range that starts with a null.
        bool plain = isNotNull(value.ast) && isNotNull(low.ast) && isNotNull(high.ast);
        QValues args{std::move(value), std::move(low), std::move(high)};
        QValue result = atomic("within", std::move(args),
            [plain](const ASTs & asts)
            {
                return makeASTFunction("and", compare("greaterOrEquals", asts[0], asts[1], plain), compare("lessOrEquals", asts[0], asts[2], plain));
            },
            scope);
        /// `within` gives booleans: `(2 within (1;3))~1` is false.
        result.setDeterminedQType(QType::Boolean);
        result.is_string = false;
        return result;
    }

    /// `$[c;a;b]`, `$[c1;a1;c2;a2;else]`: a conditional evaluates its conditions from the left, and only the branch
    /// that is selected. It matters when a branch assigns a variable: `a:0; b:$[0b;a:1;a:2]; a` is 2. A condition that
    /// is a constant selects its branch while compiling. After a condition that is not a constant, the rest is compiled
    /// into `multiIf`, which computes every branch, so there the branches must not assign variables.
    if (function_node->kind == QNodeKind::Verb && function_node->name == "$" && node->children.size() >= 4
        && std::all_of(node->children.begin() + 1, node->children.end(), [](const QNodePtr & child) { return child != nullptr; }))
    {
        auto constant_truth = [](const QValue & value) -> std::optional<bool>
        {
            if (value.kind != QValueKind::Scalar || value.depth != 0 || value.aggregated || !value.ast)
                return std::nullopt;
            const IAST * ast = value.ast.get();
            if (const auto * cast = ast->as<ASTFunction>(); cast && cast->arguments && cast->arguments->children.size() == 1
                && (cast->name == "toUInt8" || cast->name == "toInt16" || cast->name == "toInt32"))
                ast = cast->arguments->children[0].get();
            const auto * literal = ast->as<ASTLiteral>();
            if (!literal)
                return std::nullopt;
            switch (literal->value.getType())
            {
                case Field::Types::Bool: return literal->value.safeGet<bool>();
                case Field::Types::UInt64: return literal->value.safeGet<UInt64>() != 0;
                case Field::Types::Int64: return literal->value.safeGet<Int64>() != 0;
                default: return std::nullopt;
            }
        };

        const size_t count = node->children.size() - 1;
        /// An even number of arguments has no branch for the case when all the conditions are false.
        if (count % 2 == 0)
            throwQError(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, node->offset, "A conditional needs an odd number of arguments");
        size_t next = 1;
        while (next + 1 < node->children.size())
        {
            QValue condition = compile(node->children[next], env, scope);
            auto truth = constant_truth(condition);
            if (!truth)
            {
                const size_t assignments_before = env.visibleAssignments();
                QValues rest{std::move(condition)};
                for (size_t i = next + 1; i <= count; ++i)
                    rest.push_back(compile(node->children[i], env, scope));
                /// Any assignment counts, also one of the value that the name had before, like `a:old`.
                bool assigned = env.visibleAssignments() != assignments_before;
                if (assigned)
                    throwQError(ErrorCodes::NOT_IMPLEMENTED, node->offset,
                        "Assigning a variable in a branch of a conditional whose condition is not a constant is not supported");
                return callBuiltin("$", std::move(rest), env, scope, node->offset);
            }
            if (*truth)
                return compile(node->children[next + 1], env, scope);
            next += 2;
        }
        /// All the conditions are false: the last argument.
        return compile(node->children[count], env, scope);
    }

    /// q evaluates from right to left: the arguments from the last one to the first one, and then the function.
    /// It matters when an argument assigns a variable that another one reads: `a:0; a+(a:2)` is 4.
    QValues args(node->children.size() - 1);
    std::vector<bool> elided(args.size(), false);
    bool any_elided = false;
    for (size_t i = args.size(); i > 0; --i)
    {
        const auto & child = node->children[i];
        if (child)
        {
            args[i - 1] = compile(child, env, scope);
        }
        else
        {
            elided[i - 1] = true;
            any_elided = true;
        }
    }

    QValue function;
    if (function_node->kind == QNodeKind::Name)
        function = compileName(function_node, env, scope, true);
    else
        function = compile(function_node, env, scope);

    /// `f[]` calls a function without arguments.
    if (args.size() == 1 && elided[0])
    {
        if (function.kind == QValueKind::Function && function.function->lambda)
            return compileLambdaCall(*function.function->lambda, {}, env, scope);
        any_elided = true;
    }

    if (any_elided)
    {
        if (function.kind != QValueKind::Function)
            throwQError(ErrorCodes::SYNTAX_ERROR, node->offset, "Elided arguments are allowed only for functions");
        auto projection = std::make_shared<QFunction>(*function.function);
        if (projection->bound.empty())
        {
            for (size_t i = 0; i < args.size(); ++i)
                projection->bound.push_back(elided[i] ? std::nullopt : std::optional<QValue>(args[i]));
        }
        else
        {
            /// The function is a projection already, like `g` in `g:f[1]; h:g[;3]`. Its arguments stay fixed,
            /// and the new ones go to its empty slots in their order: an elided one leaves its slot empty.
            size_t next = 0;
            for (auto & slot : projection->bound)
            {
                if (slot)
                    continue;
                if (next == args.size())
                    break;
                if (!elided[next])
                    slot = args[next];
                ++next;
            }
            for (; next < args.size(); ++next)
                projection->bound.push_back(elided[next] ? std::nullopt : std::optional<QValue>(args[next]));
        }
        QValue value;
        value.kind = QValueKind::Function;
        value.function = std::move(projection);
        return value;
    }

    return applyValue(function, std::move(args), env, scope, node->offset);
}

QValue QCompiler::compile(const QNodePtr & node, QEnvironment & env, QScope * scope)
{
    /// The tree of a q program can be as deep as `max_parser_depth`, and every level takes several frames here.
    checkStackSize();
    QValue result = compileNode(node, env, scope);
    checkExpandedSize(result);
    checkListDepth(result);
    return result;
}

QValue QCompiler::compileNode(const QNodePtr & node, QEnvironment & env, QScope * scope)
{
    if (!node)
        throw Exception(ErrorCodes::SYNTAX_ERROR, "An empty expression in the q program");

    switch (node->kind)
    {
        case QNodeKind::Literal:
        {
            QValue value = compileLiteral(*node);
            value.qtype_is_exact = true;
            return value;
        }
        case QNodeKind::Name:
            return compileName(node, env, scope, false);
        case QNodeKind::Verb:
        {
            auto function = std::make_shared<QFunction>();
            function->builtin = node->name;
            QValue value;
            value.kind = QValueKind::Function;
            value.function = std::move(function);
            return value;
        }
        case QNodeKind::Derived:
        {
            QValue operand = node->children[0]->kind == QNodeKind::Name ? compileName(node->children[0], env, scope, true)
                                                                          : compile(node->children[0], env, scope);
            if (operand.kind != QValueKind::Function)
                throwQError(ErrorCodes::NOT_IMPLEMENTED, node->offset, fmt::format("The adverb '{}' applies only to functions", node->name));
            auto function = std::make_shared<QFunction>();
            function->adverb = node->name;
            function->operand = operand.function;
            QValue value;
            value.kind = QValueKind::Function;
            value.function = std::move(function);
            return value;
        }
        case QNodeKind::Apply:
            return compileApply(node, env, scope);
        case QNodeKind::List:
            return compileList(node, env, scope);
        case QNodeKind::Lambda:
        {
            auto function = std::make_shared<QFunction>();
            function->lambda = node;
            QValue value;
            value.kind = QValueKind::Function;
            value.function = std::move(function);
            return value;
        }
        case QNodeKind::Assign:
        {
            QValue value = compile(node->children[0], env, scope);
            if (value.kind == QValueKind::Column)
                throwQError(ErrorCodes::NOT_IMPLEMENTED, node->offset, "Assigning a column to a variable is not supported");
            /// `name::value` inside of a function assigns the global variable, unless the function has a local one
            /// of that name. Outside of a function, the environment is the global one.
            if (node->global && env.globals && !env.names.contains(node->name))
            {
                env.globals->names[node->name] = value;
                ++env.globals->assignments;
            }
            else
            {
                env.names[node->name] = value;
                ++env.assignments;
            }
            return value;
        }
        case QNodeKind::SQL:
            return compileSQL(*node->sql, env, scope, node->offset);
        case QNodeKind::Table:
            return compileTableLiteral(*node, env, scope);
    }
    throw Exception(ErrorCodes::SYNTAX_ERROR, "Unknown node in the q program");
}

QValue QCompiler::applyDerived(const QFunction & function, QValues args, QEnvironment & env, QScope * scope, size_t offset)
{
    const String & adverb = function.adverb;
    const QFunctionPtr & operand = function.operand;
    String glyph = operand->builtin;

    auto apply_operand = [&](QValues operand_args) { return apply(operand, std::move(operand_args), env, scope, offset); };
    /// The function of an iterator is compiled once, but it is computed once for each item (and not at all for an empty
    /// list), so it must not assign a variable that the rest of the program sees: `a:0; f:{[x] a::a+1}; f each 1 2 3`.
    auto apply_operand_to_items = [&](QValues operand_args)
    {
        const size_t assignments_before = env.visibleAssignments();
        QValue result = apply_operand(std::move(operand_args));
        if (env.visibleAssignments() != assignments_before)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, offset,
                fmt::format("Assigning a variable in the function modified by the adverb '{}' is not supported", adverb));
        return result;
    };

    /// A derived function has no arity of its own, so it can be applied to an empty list of arguments: `f:+/; f . ()`.
    if (args.empty())
        throwQError(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, offset,
            fmt::format("The function modified by the adverb '{}' is applied without arguments", adverb));

    /// Each: `f'[x;y]`, `f each x`. Each-right: `x f/: y`. Each-left: `x f\: y`.
    if (adverb == "'" || adverb == "/:" || adverb == "\\:")
    {
        std::vector<bool> mapped(args.size(), adverb == "'");
        if (adverb == "/:")
        {
            if (args.size() != 2)
                throwQError(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, offset, "Each-right takes two arguments");
            mapped[1] = true;
        }
        if (adverb == "\\:")
        {
            if (args.size() != 2)
                throwQError(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, offset, "Each-left takes two arguments");
            mapped[0] = true;
        }

        for (auto & arg : args)
            arg = toScalar(arg, offset);

        bool any_column = false;
        bool any_list = false;
        for (size_t i = 0; i < args.size(); ++i)
        {
            if (!mapped[i])
                continue;
            any_column |= args[i].kind == QValueKind::Column;
            any_list |= args[i].kind == QValueKind::Scalar && args[i].depth > 0;
        }

        if (any_column)
        {
            /// Row by row: the function is applied to the value of each row.
            QValues row_args;
            bool windowed = false;
            for (size_t i = 0; i < args.size(); ++i)
            {
                QValue arg = args[i];
                /// The argument that is not mapped is taken as a whole: `x +\: y` adds the whole column `y` to each item
                /// of `x`. A column is a list, so it is collected into the list of the partition and given to every row.
                if (!mapped[i] && arg.kind == QValueKind::Column)
                {
                    QValue list = scalar(collectColumn(columnForAggregation(arg, scope)), arg.depth + 1);
                    list.aggregated = true;
                    list.qtype = arg.qtype;
                    list.is_string = arg.is_string;
                    arg = std::move(list);
                }
                bool mapped_list = mapped[i] && arg.kind == QValueKind::Scalar && arg.depth > 0;
                QValue row = arg.kind == QValueKind::Scalar && arg.aggregated ? broadcast(arg, scope) : arg;
                if (mapped_list)
                {
                    /// A list that is mapped along with a column conforms to it: each row takes the item at its position,
                    /// and a list of another length is an error, as in q.
                    if (!scope)
                        throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "Each of a column is supported only in q-sql templates");
                    ASTPtr position = makeWindowFunction("count", {}, scope, std::nullopt, 0);
                    ASTPtr rows = windowize(makeASTFunction("count"), scope->partition, scope);
                    ASTPtr check = makeASTFunction("throwIf", makeASTFunction("notEquals", makeASTFunction("length", row.ast), rows),
                        makeLiteral(Field(String("The list of each has another length than the column in the q dialect ('length)"))));
                    row.ast = makeASTFunction("arrayElement", row.ast, makeASTFunction("plus", position, check));
                    row.depth -= 1;
                    row.windowed = true;
                }
                windowed |= row.windowed;
                row.kind = QValueKind::Scalar;
                row.windowed = false;
                row.aggregated = false;
                row_args.push_back(std::move(row));
            }
            QValue result = apply_operand_to_items(std::move(row_args));
            if (result.kind != QValueKind::Scalar || result.aggregated)
                throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "The function applied to each row must return an atom or a list");
            result.kind = QValueKind::Column;
            result.windowed = windowed;
            /// The q type of a column is not exact (see `QValue::qtype_is_exact`).
            result.qtype_is_exact = false;
            return result;
        }

        if (!any_list)
            return apply_operand(std::move(args));

        Names params;
        ASTs arrays;
        QValues element_args;
        bool aggregated = false;
        for (size_t i = 0; i < args.size(); ++i)
        {
            aggregated |= args[i].aggregated;
            if (mapped[i] && args[i].depth > 0)
            {
                String param = newLambdaParameter();
                params.push_back(param);
                arrays.push_back(args[i].ast);
                QValue element = args[i];
                element.ast = makeIdentifier(param);
                element.depth -= 1;
                element.aggregated = false;
                element_args.push_back(std::move(element));
            }
            else
            {
                QValue element = args[i];
                element_args.push_back(std::move(element));
            }
        }
        QValue body = apply_operand_to_items(std::move(element_args));
        if (body.kind != QValueKind::Scalar)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "The function applied to each item must return an atom or a list");
        auto call = makeASTFunction("arrayMap", makeLambda(params, body.ast));
        for (auto & array : arrays)
            call->arguments->children.push_back(array);
        QValue result = scalar(call, body.depth + 1);
        result.aggregated = aggregated || body.aggregated;
        result.qtype = body.qtype;
        /// The items have the q type of the results of the function, exact when it is: `({x+1} each 1 2)~2 3h` is false.
        result.qtype_is_exact = body.qtype_is_exact && body.qtype.has_value();
        /// A function that returns strings gives a list of strings: `{x} each ("abc";"de")`.
        result.is_string = body.is_string;
        return result;
    }

    /// Each-prior: `f': x` applies `f` to each item and its predecessor.
    if (adverb == "':")
    {
        if (args.size() != 1)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "Each-prior with a seed is not supported");
        if (glyph == "-")
            return callBuiltin("deltas", std::move(args), env, scope, offset);
        if (glyph == "%")
            return callBuiltin("ratios", std::move(args), env, scope, offset);
        /// The predecessor of the first item is the identity of an operator that has one (`0` for `+`, `1` for `*`),
        /// and a null for the others.
        QValue prior;
        if (glyph == "+" || glyph == "*")
            prior = callBuiltin("__qprior", {scalar(makeLiteral(Field(static_cast<UInt64>(glyph == "*"))), 0), args[0]}, env, scope, offset);
        else
            prior = callBuiltin("prev", args, env, scope, offset);
        return apply_operand_to_items({args[0], prior});
    }

    /// Over and scan.
    if (adverb == "/" || adverb == "\\")
    {
        bool over = adverb == "/";
        if (args.size() == 1)
        {
            static const std::map<String, std::pair<String, String>> folds = {
                {"+", {"sum", "sums"}},
                {"*", {"prd", "prds"}},
                {"|", {"max", "maxs"}},
                {"&", {"min", "mins"}},
                {",", {"raze", ""}},
            };
            if (auto it = folds.find(glyph); it != folds.end())
            {
                const String & builtin = over ? it->second.first : it->second.second;
                if (!builtin.empty())
                    return callBuiltin(builtin, std::move(args), env, scope, offset);
            }
        }

        if (args.size() > 2)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "Over and scan with more than two arguments are not supported");

        QValue list = toScalar(args.back(), offset);
        if (list.kind != QValueKind::Scalar || list.depth == 0)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "Over and scan of this function are supported only for lists");

        /// The general empty list `()` has no type of items (`Array(Nothing)`), so a step cannot be analyzed for it, and
        /// none is applied: the over with a seed is the seed itself, `f:{x+y}; f/[42;()]` is 42, and the scan is empty.
        const auto * list_function = list.ast->as<ASTFunction>();
        bool untyped_empty_list = list.depth == 1 && !list.is_string && !list.qtype && list_function && list_function->name == "array"
            && (!list_function->arguments || list_function->arguments->children.empty());
        if (args.size() == 2 && untyped_empty_list)
        {
            if (over)
                return toScalar(args[0], offset);
            return list;
        }

        String accumulator = newLambdaParameter();
        String item = newLambdaParameter();
        QValue element = list;
        element.ast = makeIdentifier(item);
        element.depth -= 1;
        element.aggregated = false;

        ASTPtr initial;
        ASTPtr items;
        QValue seed_value;
        /// A column as the seed, like `{x+y}/[x;1 2]` in a q-sql template, makes a fold for each row: the result is
        /// a column. An aggregate list is then the same for the rows of its group.
        bool column_seed = false;
        bool windowed = false;
        if (args.size() == 2)
        {
            seed_value = toScalar(args[0], offset);
            column_seed = seed_value.kind == QValueKind::Column;
            if (column_seed && list.aggregated)
            {
                QValue broadcast_list = broadcast(list, scope);
                list.ast = broadcast_list.ast;
                list.aggregated = false;
                windowed = true;
            }
            windowed |= column_seed && seed_value.windowed;
            initial = seed_value.ast;
            items = list.ast;
        }
        else
        {
            seed_value = element;
            ASTPtr first_index = makeLiteral(Field(static_cast<UInt64>(1)));
            /// Without a seed, the over of an empty list is the empty list itself in q, which is not a value of the
            /// type of the result here (that of an item), so it is an exception rather than an invented value.
            if (over)
                first_index = makeASTFunction("plus", first_index,
                    makeASTFunction("throwIf", makeASTFunction("empty", list.ast),
                        makeLiteral(Field(String("The over of a function without a seed is not supported for an empty list in the q dialect")))));
            initial = makeASTFunction("arrayElement", list.ast, first_index);
            items = makeASTFunction("arrayPopFront", list.ast);
        }

        /// The accumulator of `arrayFold` must keep its type, so numbers are accumulated as `Int64` or `Float64`: a float
        /// when the seed, the items, or the result of a step is a float, so that `+/[0;1.5 2.5]` is 4, not 3.
        /// An accumulator that is a simple list, like in `+/[1 2;(3 4;5 6)]`, is widened item by item.
        String widen;
        auto choose_widening = [&](std::optional<QType> step_type)
        {
            if (seed_value.depth > 1 || seed_value.is_string)
                return;
            auto is_integer = [](std::optional<QType> type)
            {
                return type == QType::Boolean || type == QType::Byte || type == QType::Short || type == QType::Int || type == QType::Long;
            };
            auto is_floating = [](std::optional<QType> type) { return type == QType::Real || type == QType::Float; };
            std::optional<QType> item_type = list.qtype;
            if (is_floating(seed_value.qtype) || is_floating(item_type) || is_floating(step_type))
                widen = "toFloat64";
            else if (is_integer(seed_value.qtype ? seed_value.qtype : item_type))
                widen = "toInt64";
        };
        /// A number can be the q null, which is a `NULL` here (see `nanAsNull`), and a step like `%` makes a nullable float even
        /// when there are no nulls, so the accumulator is always nullable: `%/[1f;2 2]` is 0.25, `{x+y}/[0;1 0N]` is null.
        auto widen_item = [&](ASTPtr ast) -> ASTPtr
        {
            return makeASTFunction("toNullable", makeASTFunction(widen, std::move(ast)));
        };
        auto widened = [&](ASTPtr ast) -> ASTPtr
        {
            if (widen.empty())
                return ast;
            if (seed_value.depth == 0)
                return widen_item(std::move(ast));
            String number = newLambdaParameter();
            return makeASTFunction("arrayMap", makeLambda({number}, widen_item(makeIdentifier(number))), std::move(ast));
        };

        /// The result of a step is a value of the generated expression. A function, a table, or a dictionary is not one.
        auto check_step = [&](const QValue & step)
        {
            if (step.kind == QValueKind::Function || step.kind == QValueKind::Dictionary || step.kind == QValueKind::Table)
                throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "Over and scan with a function that returns a function or a table are not supported");
        };

        /// The result has the aggregates of the list and of the seed, like `{x+y}/[sum x;1 2]`: then it is one value per
        /// group, and it is broadcast when it is combined with a column.
        const bool aggregated = list.aggregated || seed_value.aggregated;

        QValue acc = seed_value;
        acc.kind = QValueKind::Scalar;
        acc.aggregated = false;
        acc.windowed = false;
        /// The result of the fold for a column seed is a column, and an atom or a list otherwise.
        auto finish = [&](QValue result)
        {
            if (column_seed)
            {
                result.kind = QValueKind::Column;
                result.windowed = windowed;
                result.aggregated = false;
                /// The q type of a column is not exact (see `QValue::qtype_is_exact`).
                result.qtype_is_exact = false;
            }
            else
                result.aggregated = aggregated;
            return result;
        };
        if (over)
        {
            acc.ast = makeIdentifier(accumulator);
            QValue step = apply_operand_to_items({acc, element});
            check_step(step);
            choose_widening(step.qtype);
            initial = widened(initial);
            if (step.depth == seed_value.depth)
                step.ast = widened(step.ast);
            QValue result = scalar(makeASTFunction("arrayFold", makeLambda({accumulator, item}, step.ast), items, initial), step.depth);
            result.qtype = step.qtype;
            /// The result has the q type of a step, exact when it is: `({x+y}/[0;1 2])~3h` is false.
            result.qtype_is_exact = step.qtype_is_exact && step.qtype.has_value();
            result.is_string = step.is_string;
            return finish(std::move(result));
        }

        acc.ast = makeASTFunction("arrayElement", makeIdentifier(accumulator), makeLiteral(Field(static_cast<Int64>(-1))));
        QValue step = apply_operand_to_items({acc, element});
        check_step(step);
        if (step.depth != seed_value.depth)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "A scan with a function that changes the shape of the items is not supported");
        choose_widening(step.qtype);
        initial = widened(initial);
        ASTPtr step_ast = makeASTFunction("arrayPushBack", makeIdentifier(accumulator), widened(step.ast));
        ASTPtr result_ast = makeASTFunction("arrayFold", makeLambda({accumulator, item}, step_ast), items, makeASTFunction("array", initial));
        if (args.size() == 2)
            result_ast = makeASTFunction("arrayPopFront", result_ast);
        else
            /// Without a seed, the first item is the first result, and there is none for an empty list: the result
            /// has as many items as the list.
            result_ast = makeASTFunction("arraySlice", result_ast, makeLiteral(Field(static_cast<UInt64>(1))), makeASTFunction("length", list.ast));
        QValue result = scalar(result_ast, step.depth + 1);
        result.qtype = step.qtype;
        result.qtype_is_exact = step.qtype_is_exact && step.qtype.has_value();
        result.is_string = step.is_string;
        return finish(std::move(result));
    }

    throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, fmt::format("The adverb '{}' is not supported", adverb));
}

namespace
{

ASTPtr conjunction(const ASTs & conditions)
{
    if (conditions.size() == 1)
        return conditions[0];
    auto result = make_intrusive<ASTFunction>();
    result->name = "and";
    result->arguments = makeExpressionList(conditions);
    result->children.push_back(result->arguments);
    return result;
}

/// The layers under the main select of a q-sql template: the numbering of the rows and the columns computed before the aggregation.
/// Whether an expression refers to one of the given names.
bool refersToAnyOf(const ASTPtr & ast, const NameSet & names)
{
    checkStackSize();
    if (names.empty() || !ast)
        return false;
    if (const auto * identifier = ast->as<ASTIdentifier>(); identifier && names.contains(identifier->name()))
        return true;
    for (const auto & child : ast->children)
        if (refersToAnyOf(child, names))
            return true;
    return false;
}

ASTPtr buildSource(const QTable & source, const QScope & scope, const std::vector<std::pair<ASTPtr, String>> & pre_aggregation)
{
    ASTPtr table_expression = source.table_expression;
    if (scope.uses_row_number)
    {
        QSelectBuilder numbered;
        numbered.from = table_expression;
        numbered.select.push_back(make_intrusive<ASTAsterisk>());
        numbered.select.push_back(withAlias(makeASTFunction("rowNumberInAllBlocks"), "__qrow"));
        table_expression = makeSubqueryTableExpression(numbered.build());
    }
    /// The expressions are computed in layers: one that refers to another one (a uniform function of a uniform function,
    /// like `sums sums x`) is computed in a layer after it, because a window function cannot be in another one.
    QSelectBuilder pre;
    NameSet names_of_layer;
    auto finish_layer = [&]
    {
        if (names_of_layer.empty())
            return;
        pre.from = table_expression;
        if (scope.uses_row_number)
            pre.order_by.emplace_back(makeIdentifier("__qrow"), false);
        table_expression = makeSubqueryTableExpression(pre.build());
        pre = QSelectBuilder{};
        names_of_layer.clear();
    };
    for (const auto & [expression, name] : pre_aggregation)
    {
        if (refersToAnyOf(expression, names_of_layer))
            finish_layer();
        if (names_of_layer.empty())
            pre.select.push_back(make_intrusive<ASTAsterisk>());
        pre.select.push_back(withAlias(expression, name));
        names_of_layer.insert(name);
    }
    finish_layer();
    return table_expression;
}

/// Whether an expression of a q-sql template refers to the virtual column `i`. A nested template has its own `i`,
/// and a lambda with a parameter `i` hides it. A lambda in a variable is not seen here.
bool usesRowIndex(const QNodePtr & node)
{
    checkStackSize();
    if (!node)
        return false;
    switch (node->kind)
    {
        case QNodeKind::Name:
            return node->name == "i";
        case QNodeKind::SQL:
            return false;
        case QNodeKind::Lambda:
            if (std::find(node->params.begin(), node->params.end(), "i") != node->params.end())
                return false;
            break;
        default:
            break;
    }
    for (const auto & child : node->children)
        if (usesRowIndex(child))
            return true;
    for (const auto & column : node->key_columns)
        if (usesRowIndex(column.expression))
            return true;
    for (const auto & column : node->columns)
        if (usesRowIndex(column.expression))
            return true;
    return false;
}

bool usesRowIndex(const QSQLTemplate & sql)
{
    for (const auto & constraint : sql.where)
        if (usesRowIndex(constraint))
            return true;
    for (const auto & phrase : sql.by)
        if (usesRowIndex(phrase.expression))
            return true;
    for (const auto & phrase : sql.columns)
        if (usesRowIndex(phrase.expression))
            return true;
    return false;
}

bool hasWindow(const ASTPtr & ast)
{
    checkStackSize();
    if (const auto * function = ast->as<ASTFunction>())
    {
        if (function->isWindowFunction())
            return true;
        if (function->arguments)
            for (const auto & argument : function->arguments->children)
                if (hasWindow(argument))
                    return true;
    }
    return false;
}

}

QTable QCompiler::applyWhere(const QTable & source, const VectorWithMemoryTracking<QNodePtr> & where, QEnvironment & env)
{
    QTable current = source;
    ASTs pending;

    auto apply_pending = [&]()
    {
        if (pending.empty())
            return;
        QSelectBuilder builder;
        builder.from = current.table_expression;
        for (const auto & column : current.columns)
            builder.select.push_back(makeIdentifier(column.name));
        builder.where = conjunction(pending);
        Names keys = current.keys;
        QValue table = makeTable(builder.build(), keys, current.qtypes);
        current = *table.table;
        pending.clear();
    };

    for (const auto & constraint : where)
    {
        auto compile_constraint = [&](std::vector<std::pair<ASTPtr, String>> & pre, QScope & scope)
        {
            scope.columns = current.columns;
            scope.qtypes = current.qtypes;
            scope.pre_aggregation = &pre;
            QValue value = toScalar(compile(constraint, env, &scope), constraint->offset);
            if (value.kind == QValueKind::Scalar && value.aggregated)
                value = broadcast(value, &scope);
            if (value.kind != QValueKind::Column && value.kind != QValueKind::Scalar)
                throwQError(ErrorCodes::TYPE_MISMATCH, constraint->offset, "A constraint of the where phrase must be a boolean column");
            if (value.depth > 0)
                throwQError(ErrorCodes::TYPE_MISMATCH, constraint->offset, "A constraint of the where phrase must be a boolean column, not a list");
            return value;
        };

        std::vector<std::pair<ASTPtr, String>> pre;
        QScope scope;
        QValue value = compile_constraint(pre, scope);

        bool simple = !value.windowed && pre.empty() && !scope.uses_row_number && !hasWindow(value.ast);
        if (simple)
        {
            pending.push_back(value.ast);
            continue;
        }

        /// The constraint has aggregates or uniform functions: they apply to the rows selected by the previous constraints.
        /// It is not compiled again for them: the filtered table has the same columns, and an assignment inside of
        /// the constraint must happen once.
        apply_pending();

        String flag = newName();
        QSelectBuilder flagged;
        flagged.from = buildSource(current, scope, pre);
        flagged.select.push_back(make_intrusive<ASTAsterisk>());
        flagged.select.push_back(withAlias(value.ast, flag));

        QSelectBuilder filtered;
        filtered.from = makeSubqueryTableExpression(flagged.build());
        for (const auto & column : current.columns)
            filtered.select.push_back(makeIdentifier(column.name));
        filtered.where = makeIdentifier(flag);
        if (scope.uses_row_number)
        {
            /// Keep the order of the rows.
            flagged.order_by.emplace_back(makeIdentifier("__qrow"), false);
            filtered.from = makeSubqueryTableExpression(flagged.build());
        }
        Names keys = current.keys;
        current = *makeTable(filtered.build(), keys, current.qtypes).table;
    }

    apply_pending();
    return current;
}

QValue QCompiler::compileSQL(const QSQLTemplate & sql, QEnvironment & env, QScope * /*scope*/, size_t offset)
{
    QValue from = compile(sql.from, env, nullptr);
    if (from.kind != QValueKind::Table)
        throwQError(ErrorCodes::TYPE_MISMATCH, offset, "The source of a q-sql template must be a table");

    switch (sql.kind)
    {
        case QSQLTemplate::Kind::Select:
            return compileSelect(sql, *from.table, env);
        case QSQLTemplate::Kind::Exec:
            return compileExec(sql, *from.table, env, offset);
        case QSQLTemplate::Kind::Update:
            return compileUpdate(sql, *from.table, env);
        case QSQLTemplate::Kind::Delete:
            return compileDelete(sql, *from.table, env);
    }
    throwQError(ErrorCodes::SYNTAX_ERROR, offset, "Unknown q-sql template");
}

QValue QCompiler::compileExec(const QSQLTemplate & sql, const QTable & source, QEnvironment & env, size_t offset)
{
    /// `exec` returns a value instead of a table:
    /// - for one phrase without a name, the value of the phrase: the list of a column, or an atom for an aggregate;
    /// - with the by phrase as well, a dictionary from the keys to those values;
    /// - for several phrases or a named phrase, q returns a dictionary from the names of the columns to their values,
    ///   and without a phrase, the last record. The lists of a dictionary are of one type here, and there are no
    ///   records, so these forms are not supported. A table in place of them would give other results without
    ///   a notice: its `count` is the number of the rows, not of the columns.
    if (sql.columns.size() != 1 || !sql.columns.front().name.empty())
        throwQError(ErrorCodes::NOT_IMPLEMENTED, offset,
            "'exec' is supported with one phrase without a name: with several phrases, with a named phrase, or without "
            "a phrase it returns a dictionary of the columns or a record (use 'select')");

    /// `exec (a;b) from t` is the list of the values of the phrases `a` and `b`: for columns, a list of two lists,
    /// not a list of the pairs of each row.
    /// The where phrase is applied once, before the items, so that its assignments happen once, and the items are
    /// evaluated from the last to the first, as the items of any list of q: `a:0; exec (a;a:1) from t` is `(1 1;1 1)`.
    const QNodePtr & phrase = sql.columns.front().expression;
    if (!sql.has_by && phrase && phrase->kind == QNodeKind::List && !phrase->children.empty())
    {
        QTable filtered = source;
        QSQLTemplate items_sql = sql;
        if (!sql.where.empty())
        {
            /// The virtual column `i` is the index of the row before the filter, as in `compileSelect`.
            if (!source.columns.contains("i") && usesRowIndex(sql))
                filtered = withRowIndex(source);
            filtered = applyWhere(filtered, sql.where, env);
            items_sql.where.clear();
        }
        ASTs items(phrase->children.size());
        std::optional<QValue> first;
        bool same_type = true;
        std::vector<std::pair<std::optional<QType>, bool>> item_types;
        for (size_t i = phrase->children.size(); i > 0; --i)
        {
            const auto & child = phrase->children[i - 1];
            if (!child)
                throwQError(ErrorCodes::SYNTAX_ERROR, offset, "An empty item of the list in 'exec'");
            QSQLTemplate item_sql = items_sql;
            item_sql.columns = {QColumn{"", child}};
            QValue item = compileExec(item_sql, filtered, env, offset);
            if (item.kind != QValueKind::Scalar)
                throwQError(ErrorCodes::NOT_IMPLEMENTED, child->offset, "An item of the list in 'exec' must be a column or an atom");
            if (!first)
                first = item;
            else if (item.depth != first->depth || item.is_string != first->is_string)
                throwQError(ErrorCodes::NOT_IMPLEMENTED, child->offset,
                    "The items of the list in 'exec' must be all columns or all atoms of one kind");
            else
                same_type &= item.qtype == first->qtype;
            item_types.emplace_back(item.qtype, item.is_string);
            items[i - 1] = item.ast;
        }
        auto array = make_intrusive<ASTFunction>();
        array->name = "array";
        array->arguments = makeExpressionList(std::move(items));
        array->children.push_back(array->arguments);
        QValue result = scalar(array, first->depth + 1);
        result.is_string = first->is_string;
        result.qtype = same_type ? first->qtype : std::nullopt;
        /// Numbers of different types make an array of the promoted type, as a general list of them: in
        /// `exec (sum x;avg x) from t` the sum is a float too, and a fold over the list widens its accumulator to a float.
        if (auto promoted = promotedNumberType(item_types))
            result.qtype = promoted;
        return result;
    }

    bool single_atom = false;
    QValue table = compileSelect(sql, source, env, &single_atom);

    auto column_as_list = [&](const NameAndTypePair & column)
    {
        QSelectBuilder builder;
        builder.from = table.table->table_expression;
        builder.select.push_back(makeIdentifier(column.name));
        return toScalar(makeTable(builder.build(), {}, table.table->qtypes), offset);
    };

    if (sql.has_by)
    {
        if (table.table->keys.size() != 1 || table.table->columns.size() != 2)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, offset, "'exec' with several keys in the by phrase is not supported (use 'select')");
        QValue result;
        result.kind = QValueKind::Dictionary;
        result.dictionary = std::make_shared<std::pair<QValue, QValue>>(
            column_as_list(table.table->columns.front()), column_as_list(table.table->columns.back()));
        return result;
    }

    const auto & column = table.table->columns.front();
    if (!single_atom)
        return column_as_list(column);

    /// One row of one atom: a scalar subquery.
    QValue result = scalar(make_intrusive<ASTSubquery>(selectAll(*table.table)));
    QValue as_column = columnValue(column, table.table->qtypes);
    result.depth = as_column.depth;
    result.is_string = as_column.is_string;
    result.qtype = as_column.qtype;
    return result;
}

QTable QCompiler::withRowIndex(const QTable & table)
{
    QSelectBuilder numbered;
    numbered.from = table.table_expression;
    for (const auto & column : table.columns)
        numbered.select.push_back(makeIdentifier(column.name));
    /// A window function, not `rowNumberInAllBlocks`: a filter is not moved below it, and the rows are numbered
    /// before the where phrase removes any of them.
    auto number = makeASTFunction("row_number");
    auto definition = make_intrusive<ASTWindowDefinition>();
    number->setIsWindowFunction(true);
    number->window_definition = definition;
    number->children.push_back(definition);
    numbered.select.push_back(withAlias(makeASTFunction("toUInt64", makeASTFunction("minus", number, makeLiteral(Field(static_cast<UInt64>(1))))), "i"));
    QTypes qtypes = table.qtypes;
    qtypes["i"] = QType::Long;
    return *makeTable(numbered.build(), table.keys, qtypes).table;
}

QValue QCompiler::compileSelect(const QSQLTemplate & sql, const QTable & table, QEnvironment & env, bool * single_atom)
{
    /// The virtual column `i` is the index of the row in the table being queried, not among the rows that the where
    /// phrase (or `select[n; >c]`) leaves. So the rows are numbered before that, by a column `i` that is not shown in
    /// the result. Without a filter, the number of the row (`__qrow`) is the same.
    QTable source = table;
    bool row_index_added = false;
    if ((!sql.where.empty() || sql.limit || !sql.order_column.empty()) && !table.columns.contains("i") && usesRowIndex(sql))
    {
        source = withRowIndex(table);
        row_index_added = true;
    }

    QTable filtered = applyWhere(source, sql.where, env);

    /// `select[n; >c]`: the order and the limit apply to the rows that the where phrase leaves, before the by and select
    /// phrases see them. So `select[2] sum x from t` is the sum of the first two rows.
    if (!sql.order_column.empty() || sql.limit)
    {
        QValue rows;
        rows.kind = QValueKind::Table;
        rows.table = std::make_shared<QTable>(filtered);
        if (!sql.order_column.empty())
        {
            QValue column = scalar(makeLiteral(Field(sql.order_column)));
            column.qtype = QType::Symbol;
            column.is_string = true;
            rows = callBuiltin(sql.order_descending ? "xdesc" : "xasc", {column, rows}, env, nullptr, sql.from ? sql.from->offset : 0);
        }
        if (sql.limit)
        {
            QValue limit = compile(sql.limit, env, nullptr);
            rows = callBuiltin("#", {limit, rows}, env, nullptr, sql.limit->offset);
        }
        filtered = *rows.table;
    }

    std::vector<std::pair<ASTPtr, String>> pre;
    QScope scope;
    scope.columns = filtered.columns;
    scope.qtypes = filtered.qtypes;
    scope.pre_aggregation = &pre;

    /// The by phrase.
    Names key_names;
    ASTs key_asts;
    std::vector<std::optional<QType>> key_qtypes;
    for (const auto & phrase : sql.by)
    {
        QValue key = toScalar(compile(phrase.expression, env, &scope), phrase.expression->offset);
        key_qtypes.push_back(key.qtype);
        if (key.kind == QValueKind::Scalar && key.aggregated)
            throwQError(ErrorCodes::TYPE_MISMATCH, phrase.expression->offset, "A phrase of the by phrase cannot be an aggregate");
        if (key.kind != QValueKind::Scalar && key.kind != QValueKind::Column)
            throwQError(ErrorCodes::TYPE_MISMATCH, phrase.expression->offset, "A phrase of the by phrase must be a column");
        key_names.push_back(phrase.name.empty() ? deriveColumnName(phrase.expression) : phrase.name);
        key_asts.push_back(columnForAggregation(key, &scope));
    }

    bool grouped = sql.has_by;
    if (grouped)
    {
        scope.grouped = true;
        scope.partition = key_asts;
    }

    /// The select phrase.
    Names names;
    QValues values;
    for (const auto & phrase : sql.columns)
    {
        names.push_back(phrase.name.empty() ? deriveColumnName(phrase.expression) : phrase.name);
        values.push_back(toScalar(compile(phrase.expression, env, &scope), phrase.expression->offset));
    }

    if (sql.columns.empty())
    {
        /// `select from t` keeps all the columns; `select by k from t` keeps the last row of each group.
        std::unordered_set<String> keys_set(key_names.begin(), key_names.end());
        for (const auto & column : filtered.columns)
        {
            if (grouped && keys_set.contains(column.name))
                continue;
            if (row_index_added && column.name == "i")
                continue;
            names.push_back(column.name);
            QValue value = columnValue(column, filtered.qtypes);
            if (grouped)
            {
                value.kind = QValueKind::Scalar;
                value.aggregated = true;
                value.ast = pickFromColumn("anyLast", value.ast);
            }
            values.push_back(std::move(value));
        }
    }

    for (const auto & value : values)
        if (value.kind != QValueKind::Scalar && value.kind != QValueKind::Column)
            throw Exception(ErrorCodes::TYPE_MISMATCH, "A column of a q-sql template must be an atom, a list, or a column");

    Names all_names = key_names;
    all_names.insert(all_names.end(), names.begin(), names.end());
    makeNamesUnique(all_names);
    Names output_keys(all_names.begin(), all_names.begin() + key_names.size());
    Names output_names(all_names.begin() + key_names.size(), all_names.end());

    QSelectBuilder main;
    QSelectBuilder outer;
    Names inner_names;

    bool aggregate_mode = true;
    /// The values do not depend on the rows of the source, which is not read then.
    bool independent = false;
    if (!grouped)
        for (const auto & value : values)
            aggregate_mode &= value.kind == QValueKind::Scalar;

    if (grouped)
    {
        for (size_t i = 0; i < key_asts.size(); ++i)
        {
            String inner = newName();
            main.select.push_back(withAlias(key_asts[i], inner));
            main.group_by.push_back(makeIdentifier(inner));
            outer.select.push_back(withAlias(makeIdentifier(inner), output_keys[i]));
        }
        for (size_t i = 0; i < values.size(); ++i)
        {
            QValue value = values[i];
            if (value.kind == QValueKind::Column)
            {
                value.ast = collectColumn(columnForAggregation(value, &scope));
                value.kind = QValueKind::Scalar;
                value.depth += 1;
            }
            String inner = newName();
            main.select.push_back(withAlias(value.ast, inner));
            outer.select.push_back(withAlias(makeIdentifier(inner), output_names[i]));
        }
        for (const auto & key : output_keys)
            outer.order_by.emplace_back(makeIdentifier(key), false);
    }
    else if (aggregate_mode)
    {
        /// One row of atoms; the lists become the rows of the result, the atoms are repeated.
        bool any_aggregate = false;
        bool any_list = false;
        for (const auto & value : values)
        {
            any_aggregate |= value.aggregated;
            any_list |= value.depth > 0;
        }
        for (size_t i = 0; i < values.size(); ++i)
        {
            String inner = newName();
            main.select.push_back(withAlias(values[i].ast, inner));
            outer.select.push_back(withAlias(makeIdentifier(inner), output_names[i]));
            if (values[i].depth > 0)
                outer.array_join.push_back(makeIdentifier(inner));
        }
        if (!any_aggregate && !any_list && sql.kind == QSQLTemplate::Kind::Select)
        {
            /// Atoms only, like `select 1 from t`: q repeats them for each row of the table.
            aggregate_mode = false;
            outer.array_join.clear();
        }
        else if (!any_aggregate)
        {
            /// A list without aggregates, like `select y:10 20 from t`: the list is the column of the result, and the
            /// atoms are repeated for each of its items. The atoms of `exec 1 from t` are its result. The values do not
            /// depend on the rows, so the source is not read: the result is the same for an empty one.
            independent = true;
        }
        if (single_atom)
            *single_atom = aggregate_mode && values.size() == 1 && values.front().depth == 0
                && (values.front().aggregated || independent);
    }
    else
    {
        for (size_t i = 0; i < values.size(); ++i)
        {
            QValue value = values[i];
            if (value.kind == QValueKind::Scalar && value.aggregated)
                value = broadcast(value, &scope);
            else if (value.kind == QValueKind::Scalar && value.depth > 0)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "A list cannot be a column of a select with other columns ('length)");
            String inner = newName();
            main.select.push_back(withAlias(value.ast, inner));
            outer.select.push_back(withAlias(makeIdentifier(inner), output_names[i]));
        }
    }

    if (!independent)
        main.from = buildSource(filtered, scope, pre);
    if (scope.uses_row_number && !grouped && !aggregate_mode)
        main.order_by.emplace_back(makeIdentifier("__qrow"), false);
    outer.from = makeSubqueryTableExpression(main.build());
    outer.distinct = sql.distinct;

    QTypes result_qtypes;
    if (grouped)
        for (size_t i = 0; i < output_keys.size(); ++i)
            if (key_qtypes[i])
                result_qtypes[output_keys[i]] = *key_qtypes[i];
    for (size_t i = 0; i < output_names.size(); ++i)
        if (values[i].qtype)
            result_qtypes[output_names[i]] = *values[i].qtype;

    Names result_keys = grouped ? output_keys : Names{};
    return makeTable(outer.build(), result_keys, result_qtypes);
}

ASTPtr QCompiler::compileConstraints(const VectorWithMemoryTracking<QNodePtr> & where, QTable & table, QEnvironment & env)
{
    /// The aggregates and the uniform functions of a constraint apply to the rows that the previous constraints select,
    /// so they are calculated over the partition of those rows.
    ASTPtr condition;
    for (const auto & constraint : where)
    {
        std::vector<std::pair<ASTPtr, String>> pre;
        QScope scope;
        scope.columns = table.columns;
        scope.qtypes = table.qtypes;
        scope.pre_aggregation = &pre;
        if (condition)
        {
            scope.partition = {condition};
            scope.row_filter = condition;
        }

        QValue value = toScalar(compile(constraint, env, &scope), constraint->offset);
        if (value.kind == QValueKind::Scalar && value.aggregated)
            value = broadcast(value, &scope);
        if (value.depth > 0 || (value.kind != QValueKind::Column && value.kind != QValueKind::Scalar))
            throwQError(ErrorCodes::TYPE_MISMATCH, constraint->offset, "A constraint of the where phrase must be a boolean column");

        ASTPtr passes = condition ? ASTPtr(makeASTFunction("and", condition, value.ast)) : value.ast;
        bool simple = !value.windowed && pre.empty() && !scope.uses_row_number && !hasWindow(value.ast);
        if (simple)
        {
            condition = passes;
            continue;
        }

        /// The condition has a window function now, and a window function cannot be a key of the partition of another
        /// one. So it becomes a column of a query layer, which the next constraints and the caller refer to by its name.
        /// The column is not among the columns of the table: it only goes along with the rows.
        String flag = newName();
        QSelectBuilder flagged;
        flagged.from = buildSource(table, scope, pre);
        flagged.select.push_back(make_intrusive<ASTAsterisk>());
        flagged.select.push_back(withAlias(passes, flag));
        if (scope.uses_row_number)
            flagged.order_by.emplace_back(makeIdentifier("__qrow"), false);

        QSelectBuilder layer;
        layer.from = makeSubqueryTableExpression(flagged.build());
        for (const auto & column : table.columns)
            layer.select.push_back(makeIdentifier(column.name));
        layer.select.push_back(makeIdentifier(flag));
        table.table_expression = makeSubqueryTableExpression(layer.build());
        condition = makeIdentifier(flag);
    }
    return condition;
}

QValue QCompiler::compileUpdate(const QSQLTemplate & sql, const QTable & source, QEnvironment & env)
{
    /// The where phrase selects the rows to update.
    QTable rows = source;
    ASTPtr condition = compileConstraints(sql.where, rows, env);

    std::vector<std::pair<ASTPtr, String>> pre;
    QScope scope;
    scope.columns = source.columns;
    scope.qtypes = source.qtypes;
    scope.pre_aggregation = &pre;

    /// The keys of the groups are computed only for the rows to update, as the arguments of the aggregates (see
    /// `columnForAggregation`): `update y:sum x by g:1 div x from t where x>0` does not divide by zero.
    scope.row_filter = condition;
    for (const auto & phrase : sql.by)
    {
        QValue key = compile(phrase.expression, env, &scope);
        if (key.kind != QValueKind::Column && key.kind != QValueKind::Scalar)
            throwQError(ErrorCodes::TYPE_MISMATCH, phrase.expression->offset, "A phrase of the by phrase must be a column");
        ASTPtr key_ast = key.ast;
        if (condition)
            key_ast = makeASTFunction("if", cloneForQuery(condition), std::move(key_ast), makeLiteral(Field()));
        scope.partition.push_back(std::move(key_ast));
    }
    if (condition)
        scope.partition.push_back(condition);

    std::unordered_set<String> existing;
    for (const auto & column : source.columns)
        existing.insert(column.name);

    QSelectBuilder main;
    main.select.push_back(make_intrusive<ASTAsterisk>());
    std::map<String, String> replaced;
    Names added;
    QTypes result_qtypes = source.qtypes;
    for (const auto & phrase : sql.columns)
    {
        String name = phrase.name.empty() ? deriveColumnName(phrase.expression) : phrase.name;
        QValue value = toScalar(compile(phrase.expression, env, &scope), phrase.expression->offset);
        if (value.qtype)
            result_qtypes[name] = *value.qtype;
        else
            result_qtypes.erase(name);
        if (value.kind == QValueKind::Scalar && value.aggregated)
            value = broadcast(value, &scope);
        if (value.kind == QValueKind::Scalar && value.depth > 0)
            throwQError(ErrorCodes::NOT_IMPLEMENTED, phrase.expression->offset, "A list cannot be a column of update ('length)");
        if (value.kind != QValueKind::Scalar && value.kind != QValueKind::Column)
            throwQError(ErrorCodes::TYPE_MISMATCH, phrase.expression->offset, "A column of update must be an atom or a column");

        ASTPtr ast = value.ast;
        if (condition)
        {
            /// The rows that are not updated get the null of the type of a new column: of a symbol, it is an empty string.
            ASTPtr missing = existing.contains(name) ? ASTPtr(makeIdentifier(name))
                : (value.qtype == QType::Symbol || value.is_string ? makeLiteral(Field(String())) : makeLiteral(Field()));
            ast = makeASTFunction("if", condition, ast, std::move(missing));
        }

        String inner = newName();
        main.select.push_back(withAlias(ast, inner));
        if (existing.contains(name))
            replaced[name] = inner;
        else if (std::find(added.begin(), added.end(), name) == added.end())
        {
            added.push_back(name);
            replaced[name] = inner;
        }
        else
            replaced[name] = inner;
    }

    main.from = buildSource(rows, scope, pre);
    if (scope.uses_row_number)
        main.order_by.emplace_back(makeIdentifier("__qrow"), false);

    QSelectBuilder outer;
    outer.from = makeSubqueryTableExpression(main.build());
    for (const auto & column : source.columns)
    {
        if (auto it = replaced.find(column.name); it != replaced.end())
            outer.select.push_back(withAlias(makeIdentifier(it->second), column.name));
        else
            outer.select.push_back(makeIdentifier(column.name));
    }
    for (const auto & name : added)
        outer.select.push_back(withAlias(makeIdentifier(replaced[name]), name));

    return makeTable(outer.build(), source.keys, result_qtypes);
}

QValue QCompiler::compileDelete(const QSQLTemplate & sql, const QTable & source, QEnvironment & env)
{
    if (!sql.columns.empty())
    {
        std::unordered_set<String> deleted;
        for (const auto & phrase : sql.columns)
        {
            if (phrase.expression->kind != QNodeKind::Name)
                throwQError(ErrorCodes::SYNTAX_ERROR, phrase.expression->offset, "'delete' takes the names of the columns to delete");
            deleted.insert(phrase.expression->name);
        }
        QSelectBuilder builder;
        builder.from = source.table_expression;
        Names keys;
        for (const auto & column : source.columns)
        {
            if (deleted.contains(column.name))
                continue;
            builder.select.push_back(makeIdentifier(column.name));
        }
        for (const auto & key : source.keys)
            if (!deleted.contains(key))
                keys.push_back(key);
        if (builder.select.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'delete' cannot delete all the columns of a table");
        return makeTable(builder.build(), keys, source.qtypes);
    }

    QTable rows = source;
    ASTPtr condition = compileConstraints(sql.where, rows, env);
    if (!condition)
    {
        /// `delete from t` without the where phrase deletes all the rows:
        /// the result has the columns and the keys of the table, and no rows.
        QSelectBuilder empty;
        empty.from = source.table_expression;
        for (const auto & column : source.columns)
            empty.select.push_back(makeIdentifier(column.name));
        empty.limit = makeLiteral(Field(static_cast<UInt64>(0)));
        return makeTable(empty.build(), source.keys, source.qtypes);
    }

    String flag = newName();
    QSelectBuilder main;
    main.from = rows.table_expression;
    main.select.push_back(make_intrusive<ASTAsterisk>());
    main.select.push_back(withAlias(makeASTFunction("ifNull", condition, makeLiteral(Field(false))), flag));

    QSelectBuilder outer;
    outer.from = makeSubqueryTableExpression(main.build());
    for (const auto & column : source.columns)
        outer.select.push_back(makeIdentifier(column.name));
    outer.where = makeASTFunction("not", makeIdentifier(flag));
    return makeTable(outer.build(), source.keys, source.qtypes);
}

ASTPtr QCompiler::finalQuery(const QValue & value, const QNodePtr & statement)
{
    switch (value.kind)
    {
        case QValueKind::Table:
            return selectAll(*value.table);
        case QValueKind::Scalar:
        {
            QSelectBuilder builder;
            builder.select.push_back(withAlias(value.ast, deriveColumnName(statement)));
            return builder.build();
        }
        case QValueKind::Dictionary:
        {
            const auto & [keys, values] = *value.dictionary;
            QSelectBuilder inner;
            inner.select.push_back(withAlias(keys.ast, "key"));
            inner.select.push_back(withAlias(values.ast, "value"));
            QSelectBuilder outer;
            outer.from = makeSubqueryTableExpression(inner.build());
            outer.select = {makeIdentifier("key"), makeIdentifier("value")};
            outer.array_join = {makeIdentifier("key"), makeIdentifier("value")};
            return outer.build();
        }
        case QValueKind::Function:
        {
            QSelectBuilder builder;
            String source = value.function->lambda ? value.function->lambda->source : value.function->builtin + value.function->adverb;
            builder.select.push_back(withAlias(makeLiteral(Field(source)), "x"));
            return builder.build();
        }
        case QValueKind::Column:
            break;
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "A column cannot be the result of a q program");
}

ASTPtr QCompiler::compileProgram(const QProgram & program)
{
    CopyBudget previous_budget = copy_budget;
    copy_budget = CopyBudget{max_expanded_elements, 0};
    SCOPE_EXIT({ copy_budget = previous_budget; });

    QEnvironment globals;
    std::optional<QValue> result;
    QNodePtr result_statement;
    for (const auto & statement : program.statements)
    {
        if (!statement)
            continue;
        result = compile(statement, globals, nullptr);
        result_statement = statement;
    }
    if (!result)
        throw Exception(ErrorCodes::SYNTAX_ERROR, "Empty q program");
    return finalQuery(*result, result_statement);
}

}

ASTPtr compileQProgram(const ASTQQuery & query, ContextPtr context)
{
    QCompilerInternals::QCompiler compiler(std::move(context));
    return compiler.compileProgram(*query.program);
}

}
