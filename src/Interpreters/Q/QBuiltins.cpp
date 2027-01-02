#include <Interpreters/Q/QCompiler.h>

#include <Interpreters/Context.h>
#include <Interpreters/ReplaceQueryParameterVisitor.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Core/Settings.h>

#include <Common/Exception.h>

#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <unordered_map>
#include <unordered_set>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int TYPE_MISMATCH;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
}

namespace QCompilerInternals
{

namespace
{

struct Call
{
    QCompiler & compiler;
    const String & name;
    QValues & args;
    QEnvironment & env;
    QScope * scope;
    size_t offset;

    /// Set by a function that gives other names to the columns of its argument table. It moves their q types to the new
    /// names itself, so they are not inherited by the names: see `QCompiler::callBuiltin`.
    bool renames_columns = false;

    [[noreturn]] void fail(int code, const String & message) const
    {
        throwQError(code, offset, fmt::format("'{}': {}", name, message));
    }

    [[noreturn]] void unsupported(const String & what) const
    {
        fail(ErrorCodes::NOT_IMPLEMENTED, what + " is not supported");
    }

    void expectArgs(size_t count) const
    {
        if (args.size() != count)
            fail(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, fmt::format("expected {} arguments, got {}", count, args.size()));
    }

    QValue & arg(size_t i) { return args.at(i); }

    QValue scalarArg(size_t i) { return compiler.toScalar(args.at(i), offset); }

    const QTable & tableArg(size_t i)
    {
        if (args.at(i).kind != QValueKind::Table)
            fail(ErrorCodes::TYPE_MISMATCH, "expected a table");
        return *args.at(i).table;
    }
};

using Handler = std::function<QValue(Call &)>;

ASTPtr lit(Field value)
{
    return makeLiteral(std::move(value));
}

ASTPtr one()
{
    return lit(Field(static_cast<UInt64>(1)));
}

ASTPtr fn(const String & name, ASTs args)
{
    auto function = make_intrusive<ASTFunction>();
    function->name = name;
    function->arguments = makeExpressionList(std::move(args));
    function->children.push_back(function->arguments);
    return function;
}

ASTPtr fn(const String & name, ASTPtr a)
{
    return fn(name, ASTs{std::move(a)});
}

ASTPtr fn(const String & name, ASTPtr a, ASTPtr b)
{
    return fn(name, ASTs{std::move(a), std::move(b)});
}

ASTPtr fn(const String & name, ASTPtr a, ASTPtr b, ASTPtr c)
{
    return fn(name, ASTs{std::move(a), std::move(b), std::move(c)});
}

ASTPtr ident(const String & name)
{
    return makeIdentifier(name);
}

/// The ratio of two numbers as a floating point number, which is what the division of q is.
/// With the setting `sql_compatible_division_for_integers`, `divide` of two integers in the compiled query becomes
/// the integer division, as for a query in SQL. That is right for a query embedded with `.ch.sql`, but not for
/// the divisions that the compiler makes itself, so the dividend is a `Float64` in them.
/// The null of a float of q is a NaN, while the other functions of the dialect (`null`, the comparisons, the fills,
/// and the aggregates) know the nulls as `NULL` of ClickHouse. So a float function that makes a NaN makes a `NULL`:
/// `sqrt -1`, `0%0`, `avg 0#0.0`.
ASTPtr nanAsNull(ASTPtr value)
{
    ASTPtr is_nan = fn("isNaN", value->clone());
    return fn("if", std::move(is_nan), lit(Field()), std::move(value));
}

ASTPtr ratio(ASTPtr dividend, ASTPtr divisor)
{
    return nanAsNull(fn("divide", fn("toFloat64", std::move(dividend)), std::move(divisor)));
}

ASTPtr qualified(const String & table, const String & column)
{
    return make_intrusive<ASTIdentifier>(std::vector<String>{table, column});
}

/// An integer literal value of an atom, like `3` in `3 mavg x`.
std::optional<Int64> constantInt(const QValue & value)
{
    const IAST * ast = value.ast.get();
    if (!ast || value.depth != 0)
        return std::nullopt;
    bool negate = false;
    if (const auto * function = ast->as<ASTFunction>(); function && function->arguments && function->arguments->children.size() == 1)
    {
        if (function->name == "negate")
        {
            negate = true;
            ast = function->arguments->children[0].get();
        }
        else if (function->name == "toInt16" || function->name == "toInt32" || function->name == "toUInt8")
            ast = function->arguments->children[0].get();
    }
    const auto * literal = ast->as<ASTLiteral>();
    if (!literal)
        return std::nullopt;
    Int64 result = 0;
    if (literal->value.getType() == Field::Types::Int64)
        result = literal->value.safeGet<Int64>();
    else if (literal->value.getType() == Field::Types::UInt64)
        result = static_cast<Int64>(literal->value.safeGet<UInt64>());
    else
        return std::nullopt;
    return negate ? -result : result;
}

/// The string value of a literal symbol or string.
std::optional<String> constantString(const QValue & value)
{
    if (value.depth != 0 || !value.ast)
        return std::nullopt;
    const auto * literal = value.ast->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::String)
        return std::nullopt;
    return literal->value.safeGet<String>();
}

/// The symbols of a symbol atom or a symbol list literal.
std::optional<Strings> constantSymbols(const QValue & value)
{
    if (auto single = constantString(value))
        return Strings{*single};
    if (value.depth != 1 || !value.ast)
        return std::nullopt;
    const auto * array = value.ast->as<ASTFunction>();
    if (!array || array->name != "array")
        return std::nullopt;
    Strings result;
    for (const auto & item : array->arguments->children)
    {
        const auto * literal = item->as<ASTLiteral>();
        if (!literal || literal->value.getType() != Field::Types::String)
            return std::nullopt;
        result.push_back(literal->value.safeGet<String>());
    }
    return result;
}

/// An atomic function of one argument.
/// Whether an atom is a null of q. The null of a symbol is an empty string, and the other nulls are `NULL`.
ASTPtr isQNull(ASTPtr atom, bool symbol)
{
    if (symbol)
        return fn("empty", fn("ifNull", std::move(atom), lit(Field(String()))));
    return fn("isNull", std::move(atom));
}

bool isSymbol(const QValue & value)
{
    return value.qtype == QType::Symbol;
}

QValue unary(Call & call, const String & function, std::optional<QType> qtype = std::nullopt, bool keep_qtype = false, bool string_result = false)
{
    call.expectArgs(1);
    QValue result = call.compiler.atomic(call.name, {call.scalarArg(0)},
        [&](const ASTs & asts) { return fn(function, asts[0]); }, call.scope);
    if (keep_qtype)
        result.qtype = call.args[0].qtype;
    else
        result.qtype = qtype;
    result.qtype_is_exact = result.qtype && (!keep_qtype || call.args[0].qtype_is_exact);
    /// A function on strings keeps a symbol a symbol: `upper `abc` is a symbol.
    result.is_string = (string_result && result.qtype != QType::Symbol) || (keep_qtype && call.args[0].is_string);
    return result;
}

bool isNumberType(QType type);
bool isIntegerType(QType type);

/// A list that a function takes whole, while it maps its other argument, like the list of `bin` or the range of `within`.
/// An aggregate list, like `(sum x;2*sum x)`, is given to every row when the other argument is a column. Otherwise the
/// result is an aggregate as the list is: the caller marks it with `keepCapturedList`.
QValue captureList(Call & call, QValue list, const QValue & mapped)
{
    if (list.kind == QValueKind::Scalar && list.aggregated && mapped.kind == QValueKind::Column)
        return call.compiler.broadcast(list, call.scope);
    return list;
}

void keepCapturedList(QValue & result, const QValue & list)
{
    result.aggregated |= list.aggregated;
    result.windowed |= list.windowed;
}

/// A float function of one argument, with a null in place of a NaN, which it makes for an argument out of its domain.
QValue floatUnary(Call & call, const String & function)
{
    call.expectArgs(1);
    QValue result = call.compiler.atomic(call.name, {call.scalarArg(0)},
        [&](const ASTs & asts) { return nanAsNull(fn(function, asts[0])); }, call.scope);
    result.qtype = QType::Float;
    result.qtype_is_exact = true;
    result.is_string = false;
    return result;
}

/// The type of a sum of q: the booleans, the bytes, and the shorts add up to an int, `1b+1b` is `2i`.
std::optional<QType> sumType(std::optional<QType> type)
{
    if (type == QType::Boolean || type == QType::Byte || type == QType::Short)
        return QType::Int;
    return type;
}

/// Whether the items of a value are integers of q, whose products are exact in `Int64`, while `arrayProduct` gives a float.
/// The general empty list `()` has no type of items: it is `Array(Nothing)`, which the numeric aggregates do not take.
bool isUntypedEmptyList(const QValue & value)
{
    if (value.kind != QValueKind::Scalar || value.depth != 1 || value.is_string || value.qtype)
        return false;
    const auto * function = value.ast->as<ASTFunction>();
    return function && function->name == "array" && (!function->arguments || function->arguments->children.empty());
}

/// The reduction of the general empty list is the identity of the reduction: `sum ()` is 0, `prd ()` is 1.
std::optional<QValue> reduceUntypedEmptyList(Call & call, Field identity, QType qtype)
{
    call.expectArgs(1);
    if (!isUntypedEmptyList(call.arg(0)))
        return std::nullopt;
    bool is_null = identity.isNull();
    QValue result = QCompiler::scalar(is_null
        ? fn("CAST", lit(Field()), lit(Field(fmt::format("Nullable({})", qTypeToClickHouseType(qtype)))))
        : lit(std::move(identity)));
    result.aggregated = call.arg(0).aggregated;
    result.setDeterminedQType(qtype);
    return result;
}

bool hasIntegerItems(const QValue & value)
{
    return !value.is_string && value.qtype && (isIntegerType(*value.qtype) || value.qtype == QType::Boolean);
}

/// The type of the result of arithmetic on two numbers of different types, as q promotes them: a float, else a real,
/// else a long, and the smaller integers make an int.
QType promoteNumbers(QType left, QType right)
{
    auto rank = [](QType type)
    {
        switch (type)
        {
            case QType::Float: return 4;
            case QType::Real: return 3;
            case QType::Long: return 2;
            default: return 1;
        }
    };
    switch (std::max(rank(left), rank(right)))
    {
        case 4: return QType::Float;
        case 3: return QType::Real;
        case 2: return QType::Long;
        default: return QType::Int;
    }
}

/// An atomic function of two arguments.
/// `not` and the unary `~`: a null is not zero in q, so its negation is false, while `not` of ClickHouse gives a `NULL`.
QValue negation(Call & call)
{
    call.expectArgs(1);
    QValue result = call.compiler.atomic(call.name, {call.scalarArg(0)},
        [&](const ASTs & asts) { return fn("ifNull", fn("not", asts[0]), lit(Field(static_cast<UInt64>(0)))); }, call.scope);
    result.qtype = QType::Boolean;
    result.qtype_is_exact = true;
    result.is_string = false;
    return result;
}

QValue binary(Call & call, const std::function<ASTPtr(ASTPtr, ASTPtr)> & make, std::optional<QType> qtype = std::nullopt)
{
    call.expectArgs(2);
    QValue left = call.scalarArg(0);
    QValue right = call.scalarArg(1);
    QValue result = call.compiler.atomic(call.name, {left, right},
        [&](const ASTs & asts) { return make(asts[0], asts[1]); }, call.scope);
    if (qtype)
        result.qtype = qtype;
    else if (left.qtype == right.qtype)
        result.qtype = left.qtype;
    else if (left.qtype && right.qtype && !left.is_string && !right.is_string && isNumberType(*left.qtype) && isNumberType(*right.qtype))
        /// The result is known to be a number, which the arithmetic of a temporal value and a number looks at.
        result.qtype = promoteNumbers(*left.qtype, *right.qtype);
    else
        result.qtype = std::nullopt;
    /// The type is exact when the function gives it, or when it follows from the exact types of both arguments.
    result.qtype_is_exact = result.qtype && (qtype || (left.qtype_is_exact && right.qtype_is_exact));
    return result;
}

QValue binaryFunction(Call & call, const String & function, std::optional<QType> qtype = std::nullopt)
{
    return binary(call, [&](ASTPtr a, ASTPtr b) { return fn(function, std::move(a), std::move(b)); }, qtype);
}

/// `+`, `-`, and `*` of two numbers. The arithmetic of booleans, bytes, and shorts makes ints: `1b+1b` is `2i`.
/// The arithmetic of floats makes the q null where it makes a NaN, as `nanAsNull` does: `0w-0w` is `0n`.
QValue arithmetic(Call & call, const String & function)
{
    call.expectArgs(2);
    auto is_number = [](const QValue & value) { return !value.is_string && value.qtype && isNumberType(*value.qtype); };
    auto is_floating = [](const QValue & value) { return value.qtype == QType::Float || value.qtype == QType::Real; };
    const QValue & left = call.arg(0);
    const QValue & right = call.arg(1);
    bool floating = is_number(left) && is_number(right) && (is_floating(left) || is_floating(right));
    QValue result = binary(call, [&](ASTPtr a, ASTPtr b)
    {
        ASTPtr computed = fn(function, std::move(a), std::move(b));
        return floating ? nanAsNull(std::move(computed)) : computed;
    });
    result.qtype = sumType(result.qtype);
    return result;
}

}

/// In ClickHouse a comparison with a `NULL` is a `NULL`, so `0N=0N` would not be true and `where x=0N` would select nothing.
/// The plain function of ClickHouse also lets a filter use the indices of the table.
ASTPtr compare(const String & function, ASTPtr left, ASTPtr right, bool plain)
{
    if (plain)
        return fn(function, std::move(left), std::move(right));
    if (function == "equals")
        return fn("isNotDistinctFrom", std::move(left), std::move(right));
    if (function == "notEquals")
        return fn("not", fn("isNotDistinctFrom", std::move(left), std::move(right)));

    /// The result when at least one of the values is a null.
    ASTPtr with_null;
    if (function == "less")
        with_null = fn("and", fn("isNull", left), fn("isNotNull", right));
    else if (function == "greater")
        with_null = fn("and", fn("isNotNull", left), fn("isNull", right));
    else if (function == "lessOrEquals")
        with_null = fn("isNull", left);
    else
        with_null = fn("isNull", right);
    return fn("ifNull", fn(function, left, right), std::move(with_null));
}

namespace
{

QValue comparison(Call & call, const String & function)
{
    call.expectArgs(2);
    bool plain = call.compiler.isNotNull(call.arg(0).ast) && call.compiler.isNotNull(call.arg(1).ast);
    return binary(call, [&](ASTPtr a, ASTPtr b) { return compare(function, std::move(a), std::move(b), plain); }, QType::Boolean);
}

/// An aggregate: a column folds into a scalar per group, a list into an atom, an atom stays as is.
/// `fold_atom`: an atom is folded as a list of one item, for the aggregates that are not the identity on one value,
/// such as the variance, which is zero for one value.
QValue aggregate(Call & call, const std::function<ASTPtr(ASTPtr)> & over_column, const std::function<ASTPtr(ASTPtr)> & over_list,
    bool atom_is_one = false, std::optional<QType> qtype = std::nullopt, bool fold_atom = false)
{
    call.expectArgs(1);
    QValue value = call.scalarArg(0);
    QValue result;
    if (value.kind == QValueKind::Column)
    {
        if (value.depth > 0)
            call.unsupported("Aggregating a column of lists");
        result = QCompiler::scalar(over_column(call.compiler.columnForAggregation(value, call.scope)));
        result.aggregated = true;
        if (call.scope && !call.scope->grouped && !call.scope->pre_aggregation)
            call.unsupported("Aggregating outside a q-sql template");
    }
    else if (value.depth > 0 && !(value.is_string && value.depth == 0))
    {
        result = QCompiler::scalar(over_list(value.ast), value.depth - 1);
        result.aggregated = value.aggregated;
    }
    else if (atom_is_one)
    {
        result = QCompiler::scalar(value.is_string ? fn("length", value.ast) : one());
        result.aggregated = value.aggregated;
    }
    else if (fold_atom)
    {
        result = QCompiler::scalar(over_list(fn("array", value.ast)));
        result.aggregated = value.aggregated;
    }
    else
        result = value;
    result.qtype = qtype ? qtype : value.qtype;
    if (qtype)
        result.is_string = false;
    /// The q type given by the aggregate itself is exact, like the float of `avg`: `(avg 1 3)~2` is false. Otherwise the
    /// result has the q type of the items: exact for a list of literals, not for a column (see `QValue::qtype_is_exact`).
    result.qtype_is_exact = result.qtype && (qtype || (value.kind != QValueKind::Column && value.qtype_is_exact));
    return result;
}

/// An aggregate function of ClickHouse over a column, and the same function over a list (`arrayReduce`),
/// so that both skip the nulls: the array functions like `arraySum` do not take nullable items at all.
QValue simpleAggregate(Call & call, const String & function, std::optional<QType> qtype = std::nullopt, bool fold_atom = false)
{
    return aggregate(call,
        [&](ASTPtr column) { return fn(function, std::move(column)); },
        [&](ASTPtr list) { return fn("arrayReduce", lit(Field(function)), std::move(list)); },
        false, qtype, fold_atom);
}

/// A statistical aggregate of floats (`var`, `dev`, and their sample variants): ClickHouse gives a NaN where q gives
/// its null, as for the variance of nothing (`var 0#1f`), so the NaN is made the q null, as in `nanAsNull`.
QValue floatAggregate(Call & call, const String & function, bool fold_atom)
{
    return aggregate(call,
        [&](ASTPtr column) { return nanAsNull(fn(function, std::move(column))); },
        [&](ASTPtr list) { return nanAsNull(fn("arrayReduce", lit(Field(function)), std::move(list))); },
        false, QType::Float, fold_atom);
}

/// The identity of `min` (positive infinity) or `max` (negative infinity) of q: the result for nothing but nulls, which
/// ClickHouse gives as a `NULL`. Only for the types where the infinity is known: the floating point numbers, and the
/// integers of an exact q type (an integer column of ClickHouse can be unsigned, and has no negative infinity of q).
ASTPtr extremumIdentity(const QValue & value, bool minimum)
{
    if (!value.qtype)
        return nullptr;
    auto integer = [&](Int64 max, const char * cast) -> ASTPtr
    {
        if (!value.qtype_is_exact)
            return nullptr;
        ASTPtr literal = lit(Field(minimum ? max : -max));
        return cast ? fn(cast, std::move(literal)) : literal;
    };
    const Float64 infinity = minimum ? std::numeric_limits<Float64>::infinity() : -std::numeric_limits<Float64>::infinity();
    switch (*value.qtype)
    {
        case QType::Float: return lit(Field(infinity));
        case QType::Real: return fn("toFloat32", lit(Field(infinity)));
        case QType::Long: return integer(std::numeric_limits<Int64>::max(), nullptr);
        case QType::Int: return integer(std::numeric_limits<Int32>::max(), "toInt32");
        case QType::Short: return integer(std::numeric_limits<Int16>::max(), "toInt16");
        default: return nullptr;
    }
}

/// `min` and `max`: the nulls are skipped, and nothing (an empty list, or nothing but nulls) gives the identity of the
/// function. ClickHouse `min` of nothing is the default of the type (zero) for a type that is not nullable, so the
/// `OrNull` combinator makes it a `NULL` that is replaced with the identity.
QValue extremum(Call & call, bool minimum)
{
    call.expectArgs(1);
    const QValue & arg = call.arg(0);
    bool folded = arg.kind == QValueKind::Column || (arg.kind == QValueKind::Scalar && arg.depth > 0);
    String function = minimum ? "min" : "max";
    ASTPtr identity = folded ? extremumIdentity(arg, minimum) : nullptr;
    QValue result = simpleAggregate(call, identity ? function + "OrNull" : function);
    if (identity && result.depth == 0)
        result.ast = fn("ifNull", result.ast, std::move(identity));
    /// The extremum of a list has the q type of its items: exact for a list of literals. A column has no exact q type.
    result.qtype_is_exact = arg.kind != QValueKind::Column && arg.qtype_is_exact && result.qtype;
    return result;
}

/// The aggregates that q defines item by item for a list of lists of numbers (`sum`, `prd`, `min`, `max`, `avg`): the
/// aggregate of the first items of the lists, of the second items, and so on. `sum (1 2;3 4)` is `4 6`, and
/// `min (1 4;2 3)` is `1 3` (not the least of the lists by their order). Each aggregate is the same function on the list
/// of the items at one position, so it keeps its q type as for a simple list. Unlike the aggregate of a simple list, it
/// does not skip the nulls: the lists are added (multiplied, compared) item by item, and a null item makes a null, so
/// `sum (1 0N;3 4)` is `4 0N`. A null is the least of all values in q, so `min` gives it too, while `max` skips it.
std::optional<QValue> aggregateItemwise(Call & call, const String & function)
{
    if (call.args.size() != 1)
        return std::nullopt;
    const QValue & arg = call.arg(0);
    if (arg.kind != QValueKind::Scalar || arg.depth != 2 || arg.is_string || (arg.qtype && !isNumberType(*arg.qtype)))
        return std::nullopt;
    String index = call.compiler.newLambdaParameter();
    String row = call.compiler.newLambdaParameter();
    QValue items = QCompiler::scalar(fn("arrayMap", makeLambda({row}, fn("arrayElement", ident(row), ident(index))), arg.ast->clone()), 1);
    items.qtype = arg.qtype;
    items.qtype_is_exact = arg.qtype_is_exact;
    items.aggregated = arg.aggregated;
    QValue item = call.compiler.callBuiltin(function, {items}, call.env, call.scope, call.offset);
    ASTPtr item_ast = item.ast;
    if (function != "max")
    {
        String x = call.compiler.newLambdaParameter();
        item_ast = fn("if", fn("arrayExists", makeLambda({x}, fn("isNull", ident(x))), items.ast->clone()), lit(Field()), std::move(item_ast));
    }
    /// The lists are added item by item, so they must have the same length, as for `+` of two lists: `sum (1 2;3 4 5)` is
    /// an error, not `4 6`.
    String other = call.compiler.newLambdaParameter();
    ASTPtr lengths = fn("arrayMap", makeLambda({other}, fn("length", ident(other))), arg.ast->clone());
    ASTPtr check = fn("throwIf", fn("greater", fn("length", fn("arrayDistinct", std::move(lengths))), one()),
        lit(Field(String("The lists of an aggregate item by item have different lengths in the q dialect ('length)"))));
    QValue result = QCompiler::scalar(
        fn("arrayMap", makeLambda({index}, std::move(item_ast)),
            fn("arrayEnumerate", fn("arrayElement", arg.ast->clone(), fn("plus", one(), std::move(check))))), 1);
    result.qtype = item.qtype;
    result.qtype_is_exact = item.qtype_is_exact;
    result.aggregated = arg.aggregated;
    return result;
}

/// The items of a list without the nulls, with the type of the items not nullable.
ASTPtr withoutNulls(QCompiler & compiler, ASTPtr list)
{
    String item = compiler.newLambdaParameter();
    String kept = compiler.newLambdaParameter();
    return fn("arrayMap", makeLambda({kept}, fn("assumeNotNull", ident(kept))),
        fn("arrayFilter", makeLambda({item}, fn("isNotNull", ident(item))), std::move(list)));
}

/// The items of a list with zeros in place of the nulls.
ASTPtr nullsAsZeros(QCompiler & compiler, ASTPtr list)
{
    String item = compiler.newLambdaParameter();
    return fn("arrayMap", makeLambda({item}, fn("ifNull", ident(item), lit(Field(static_cast<UInt64>(0))))), std::move(list));
}

/// An aggregate function over ranges of a list, one range `(index, length)` for every item: the running and the moving
/// aggregates. `arrayReduceInRanges` evaluates them on a structure like a segment tree, in `n log n`. An aggregate of
/// a slice of the list for every item would make all the slices at once: `n^2` items for the prefixes.
ASTPtr reduceInRanges(QCompiler & compiler, const String & function, const ASTPtr & list, const std::function<ASTPtr(ASTPtr)> & range)
{
    String index = compiler.newLambdaParameter();
    return fn("arrayReduceInRanges", ASTs{lit(Field(function)),
        fn("arrayMap", makeLambda({index}, range(ident(index))), fn("arrayEnumerate", list)), list});
}

/// The running products of a list: each of them is the previous one times the item, the order in which q multiplies,
/// with a null taken for one. ClickHouse has no cumulative product, and the product of the prefix of every item makes
/// all the prefixes at once: `n^2` items. So the list is cut into blocks. The products at the ends of the blocks are
/// folded over the blocks, and the products inside of a block are folded from the product before the block. A fold
/// holds an array of the size of a block or of the number of the blocks, so nothing of the size `n^2` is made.
ASTPtr runningProducts(QCompiler & compiler, ASTPtr list, bool integer)
{
    const UInt64 block_size = 256;
    /// The products of integers are integers: a float loses the precision above 2^53.
    const char * number_type = integer ? "toInt64" : "toFloat64";
    auto one_float = [number_type] { return fn(number_type, one()); };
    auto last = [](const String & array) { return fn("arrayElement", ident(array), lit(Field(static_cast<Int64>(-1)))); };
    auto no_products = [integer] { return fn(integer ? "emptyArrayInt64" : "emptyArrayFloat64", ASTs{}); };

    /// The list with ones in place of the nulls, and its blocks.
    String items = compiler.newLambdaParameter();
    String blocks = compiler.newLambdaParameter();

    /// The product at the end of every block: the product at the end of the previous one times the items of the block.
    String ends = compiler.newLambdaParameter();
    String block_of_end = compiler.newLambdaParameter();
    String product = compiler.newLambdaParameter();
    String factor = compiler.newLambdaParameter();
    ASTPtr end_of_block = fn("arrayFold", makeLambda({product, factor}, fn("multiply", ident(product), ident(factor))),
        ident(block_of_end), fn("if", fn("empty", ident(ends)), one_float(), last(ends)));
    ASTPtr block_ends = fn("arrayFold", makeLambda({ends, block_of_end}, fn("arrayPushBack", ident(ends), end_of_block)),
        ident(blocks), no_products());

    /// The product before every block: one, and then the ends of the previous blocks.
    ASTPtr block_starts = fn("arraySlice", fn("arrayPushFront", block_ends, one_float()), one(), fn("length", ident(blocks)));

    /// The products inside of every block.
    String block = compiler.newLambdaParameter();
    String start = compiler.newLambdaParameter();
    String products = compiler.newLambdaParameter();
    String item = compiler.newLambdaParameter();
    ASTPtr products_of_block = fn("arrayFold",
        makeLambda({products, item},
            fn("arrayPushBack", ident(products), fn("multiply", fn("if", fn("empty", ident(products)), ident(start), last(products)), ident(item)))),
        ident(block), no_products());
    ASTPtr all_products = fn("arrayFlatten", fn("arrayMap", makeLambda({block, start}, products_of_block), ident(blocks), block_starts));

    /// `arrayMap(name -> body, [value])[1]` gives a name to a value that the body uses several times.
    auto bind = [](const String & name, ASTPtr value, ASTPtr body)
    {
        return fn("arrayElement", fn("arrayMap", makeLambda({name}, std::move(body)), fn("array", std::move(value))), one());
    };

    /// A block starts at the items 1, 1 + block_size, 1 + 2 * block_size, and so on.
    String value = compiler.newLambdaParameter();
    String position = compiler.newLambdaParameter();
    ASTPtr split = fn("arraySplit",
        makeLambda({value, position}, fn("equals", fn("modulo", ident(position), lit(Field(block_size))), one())),
        ident(items), fn("arrayEnumerate", ident(items)));

    String nullable_item = compiler.newLambdaParameter();
    ASTPtr without_nulls = fn("arrayMap", makeLambda({nullable_item}, fn(number_type, fn("ifNull", ident(nullable_item), one()))), std::move(list));
    return bind(items, without_nulls, bind(blocks, split, all_products));
}

/// A uniform function: a column becomes a window function, a list an array function.
QValue uniform(Call & call, const std::function<ASTPtr(ASTPtr)> & over_column, const std::function<ASTPtr(ASTPtr)> & over_list)
{
    QValue value = call.scalarArg(call.args.size() - 1);
    if (value.kind == QValueKind::Column)
    {
        if (value.depth > 0)
            call.unsupported("A uniform function of a column of lists");
        /// A window function cannot be in the argument of another one: a uniform function of a uniform function, like
        /// `sums sums x` or `sums prev x`, takes the inner one computed before (see `columnForAggregation`).
        if (value.windowed && call.scope && call.scope->pre_aggregation)
        {
            value.ast = call.compiler.columnForAggregation(value, call.scope);
            value.windowed = false;
        }
        QValue result = value;
        result.ast = over_column(value.ast);
        result.windowed = true;
        return result;
    }
    if (value.depth == 0)
        return value;
    QValue result = value;
    result.ast = over_list(value.ast);
    return result;
}

/// The running or moving sums (products, averages) of floats make a NaN where q makes its null, as `sums 0w -0w` is
/// `0w 0n`: the NaN is made the q null, as in `nanAsNull`, both for a column and for a list (of the result of `uniform`).
/// The items that are not floats (as far as their q type tells) never make a NaN, and their result stays not nullable.
void nansAsNulls(QCompiler & compiler, QValue & result, const QValue & arg)
{
    if (result.ast == arg.ast || arg.is_string)
        return;
    if (result.kind == QValueKind::Column)
        result.ast = nanAsNull(result.ast);
    else if (result.depth == 1)
    {
        String item = compiler.newLambdaParameter();
        result.ast = fn("arrayMap", makeLambda({item}, nanAsNull(ident(item))), result.ast);
    }
}

/// The same for the results that are floats only for the items that are floats, as the sums.
void floatNansAsNulls(QCompiler & compiler, QValue & result, const QValue & arg)
{
    if (arg.qtype && arg.qtype != QType::Float && arg.qtype != QType::Real)
        return;
    nansAsNulls(compiler, result, arg);
}

/// `arrayMap((v, i) -> body, list, arrayEnumerate(list))`: a function of the items and their 1-based indices.
ASTPtr mapWithIndex(QCompiler & compiler, const ASTPtr & list, const std::function<ASTPtr(ASTPtr, ASTPtr)> & body)
{
    String item = compiler.newLambdaParameter();
    String index = compiler.newLambdaParameter();
    return fn("arrayMap", makeLambda({item, index}, body(ident(item), ident(index))), list, fn("arrayEnumerate", list));
}

/// The distinct items of a list, in the order of their first occurrence, with a null kept as an item, as in q:
/// `arrayDistinct` skips the nulls, but not the tuples that contain them.
ASTPtr distinctKeepingNulls(QCompiler & compiler, const ASTPtr & list)
{
    String item = compiler.newLambdaParameter();
    String wrapped = compiler.newLambdaParameter();
    ASTPtr tuples = fn("arrayMap", makeLambda({item}, fn("tuple", ident(item))), list);
    return fn("arrayMap", makeLambda({wrapped}, fn("tupleElement", ident(wrapped), one())), fn("arrayDistinct", std::move(tuples)));
}

/// The item before the one at `index`, and `first` for the first item, which has no predecessor.
ASTPtr previousItem(const ASTPtr & list, const ASTPtr & index, ASTPtr first = lit(Field()))
{
    return fn("if", fn("equals", index, one()), std::move(first), fn("arrayElement", list, fn("minus", index, one())));
}

/// Converts a q `like` pattern into a regular expression.
String likePatternToRegexp(const String & pattern)
{
    String result = "^";
    for (size_t i = 0; i < pattern.size(); ++i)
    {
        char c = pattern[i];
        switch (c)
        {
            case '*': result += ".*"; break;
            case '?': result += "."; break;
            case '[':
            {
                size_t close = pattern.find(']', i + 1);
                if (close == String::npos)
                {
                    result += "\\[";
                    break;
                }
                String set = pattern.substr(i + 1, close - i - 1);
                if (!set.empty() && set[0] == '^')
                    result += "[^" + set.substr(1) + "]";
                else
                    result += "[" + set + "]";
                i = close;
                break;
            }
            case '.': case '+': case '(': case ')': case '{': case '}': case '|': case '\\': case '$': case '^':
                result += '\\';
                result += c;
                break;
            default:
                result += c;
        }
    }
    result += "$";
    return result;
}

/// The ClickHouse type for a q cast name: a type name (`` `int ``) or a type char (`"i"`).
std::optional<String> castTypeName(const String & name)
{
    static const std::unordered_map<String, String> names = {
        {"boolean", "b"}, {"guid", "g"}, {"byte", "x"}, {"short", "h"}, {"int", "i"}, {"long", "j"}, {"real", "e"},
        {"float", "f"}, {"char", "c"}, {"symbol", "s"}, {"timestamp", "p"}, {"month", "m"}, {"date", "d"},
        {"datetime", "z"}, {"timespan", "n"}, {"minute", "u"}, {"second", "v"}, {"time", "t"},
    };
    String code = name;
    if (auto it = names.find(name); it != names.end())
        code = it->second;
    if (code.size() != 1)
        return std::nullopt;
    switch (code[0])
    {
        case 'b': return "Bool";
        case 'g': return "UUID";
        case 'x': return "UInt8";
        case 'h': return "Int16";
        case 'i': return "Int32";
        case 'j': return "Int64";
        case 'e': return "Float32";
        case 'f': return "Float64";
        case 'c': case 's': return "String";
        case 'p': return "DateTime64(9, 'UTC')";
        case 'm': case 'd': return "Date32";
        case 'z': return "DateTime64(3, 'UTC')";
        case 'n': return "Time64(9)";
        case 'u': case 'v': return "Time";
        case 't': return "Time64(3)";
        default: return std::nullopt;
    }
}

/// The q type of a cast name.
std::optional<QType> castQType(const String & name)
{
    static const std::unordered_map<String, QType> types = {
        {"b", QType::Boolean}, {"x", QType::Byte}, {"h", QType::Short}, {"i", QType::Int}, {"j", QType::Long}, {"e", QType::Real},
        {"f", QType::Float}, {"s", QType::Symbol}, {"p", QType::Timestamp}, {"m", QType::Month}, {"d", QType::Date},
        {"z", QType::Datetime}, {"n", QType::Timespan}, {"u", QType::Minute}, {"v", QType::Second}, {"t", QType::Time},
        {"boolean", QType::Boolean}, {"byte", QType::Byte}, {"short", QType::Short}, {"int", QType::Int}, {"long", QType::Long},
        {"real", QType::Real}, {"float", QType::Float}, {"symbol", QType::Symbol}, {"timestamp", QType::Timestamp},
        {"month", QType::Month}, {"date", QType::Date}, {"datetime", QType::Datetime}, {"timespan", QType::Timespan},
        {"minute", QType::Minute}, {"second", QType::Second}, {"time", QType::Time},
    };
    if (auto it = types.find(name); it != types.end())
        return it->second;
    return std::nullopt;
}

/// A temporal accessor: `x.hh`, `` `hh$x ``.
std::optional<std::pair<std::function<ASTPtr(ASTPtr)>, QType>> accessor(const String & name)
{
    using Make = std::function<ASTPtr(ASTPtr)>;
    static const std::unordered_map<String, std::pair<Make, QType>> accessors = {
        {"year", {[](ASTPtr x) { return fn("toYear", x); }, QType::Int}},
        {"mm", {[](ASTPtr x) { return fn("toMonth", x); }, QType::Int}},
        {"dd", {[](ASTPtr x) { return fn("toDayOfMonth", x); }, QType::Int}},
        {"hh", {[](ASTPtr x) { return fn("toHour", x); }, QType::Int}},
        {"uu", {[](ASTPtr x) { return fn("toMinute", x); }, QType::Int}},
        {"ss", {[](ASTPtr x) { return fn("toSecond", x); }, QType::Int}},
        {"date", {[](ASTPtr x) { return fn("toDate32", x); }, QType::Date}},
        /// `toStartOfMonth` and `toMonday` give a `Date`, which clamps the dates before 1970: the day is shifted in `Date32`.
        {"month", {[](ASTPtr x)
            {
                ASTPtr date = fn("toDate32", x);
                return fn("addDays", date, fn("minus", lit(Field(static_cast<Int64>(1))), fn("toDayOfMonth", date->clone())));
            }, QType::Month}},
        {"week", {[](ASTPtr x)
            {
                ASTPtr date = fn("toDate32", x);
                return fn("subtractDays", date, fn("minus", fn("toDayOfWeek", date->clone()), lit(Field(static_cast<Int64>(1)))));
            }, QType::Date}},
        {"minute", {[](ASTPtr x) { return fn("toTime", fn("toStartOfMinute", x)); }, QType::Minute}},
        {"second", {[](ASTPtr x) { return fn("toTime", x); }, QType::Second}},
        {"time", {[](ASTPtr x) { return fn("toTime64", x, lit(Field(static_cast<UInt64>(3)))); }, QType::Time}},
    };
    if (auto it = accessors.find(name); it != accessors.end())
        return it->second;
    return std::nullopt;
}

bool isIntegerType(QType type)
{
    return type == QType::Byte || type == QType::Short || type == QType::Int || type == QType::Long;
}

bool isNumberType(QType type)
{
    return isIntegerType(type) || type == QType::Boolean || type == QType::Real || type == QType::Float;
}

bool isTemporalType(QType type)
{
    switch (type)
    {
        case QType::Timestamp:
        case QType::Month:
        case QType::Date:
        case QType::Datetime:
        case QType::Timespan:
        case QType::Minute:
        case QType::Second:
        case QType::Time:
            return true;
        default:
            return false;
    }
}

/// The time zone of the timestamps of q: a temporal value of q is a count of units without a time zone, so the literals,
/// the origin, and the conversions are in UTC, where every day has the same length.
ASTPtr utc()
{
    return lit(Field(String("UTC")));
}

/// The origin of the temporal types of q: 2000.01.01.
ASTPtr epochDateTime(UInt64 scale)
{
    return fn("toDateTime64", lit(Field(String("2000-01-01 00:00:00"))), lit(Field(scale)), utc());
}

ASTPtr epochDate()
{
    return fn("toDate32", lit(Field(String("2000-01-01"))));
}

/// Rounds a number to the nearest integer the way q does: an exact half goes away from zero, so `"i"$9.5` is 10 and
/// `"i"$-2.5` is -3. The `round` of ClickHouse takes the even neighbor of an exact half of a float.
ASTPtr qRound(ASTPtr number)
{
    ASTPtr truncated = fn("trunc", number->clone());
    ASTPtr is_half = fn("equals", fn("abs", fn("minus", number->clone(), truncated->clone())), lit(Field(0.5)));
    ASTPtr away_from_zero = fn("plus", std::move(truncated), fn("sign", number->clone()));
    return fn("if", std::move(is_half), std::move(away_from_zero), fn("round", std::move(number)));
}

/// q rounds a number when it converts it to an integer or to a count of units.
ASTPtr roundedInteger(ASTPtr number)
{
    return fn("toInt64", qRound(std::move(number)));
}

/// A temporal value from a number: the number counts the units of the type in q, from its origin in q.
/// A timestamp is nanoseconds since 2000.01.01, a datetime is days (with a fraction), a date is days, a month is months,
/// a timespan is nanoseconds, a time is milliseconds, and a second and a minute are seconds and minutes.
/// The conversion functions keep a null (`CAST` would throw with the default `cast_keep_nullable = 0`).
ASTPtr numberToTemporal(ASTPtr number, QType type, const Call & call)
{
    auto scale = [] { return lit(Field(static_cast<UInt64>(9))); };
    switch (type)
    {
        case QType::Timestamp:
            return fn("addNanoseconds", epochDateTime(9), roundedInteger(std::move(number)));
        case QType::Datetime:
            return fn("addMilliseconds", epochDateTime(3),
                roundedInteger(fn("multiply", std::move(number), lit(Field(static_cast<UInt64>(86'400'000))))));
        case QType::Date:
            return fn("addDays", epochDate(), roundedInteger(std::move(number)));
        case QType::Month:
            return fn("addMonths", epochDate(), roundedInteger(std::move(number)));
        case QType::Timespan:
            return fn("toTime64", fn("divide", fn("toDecimal128", qRound(std::move(number)), scale()), lit(Field(static_cast<UInt64>(1'000'000'000)))),
                scale());
        case QType::Time:
            return fn("toTime64", fn("divide", fn("toDecimal128", qRound(std::move(number)), scale()), lit(Field(static_cast<UInt64>(1000)))),
                lit(Field(static_cast<UInt64>(3))));
        case QType::Second:
            return fn("toTime", roundedInteger(std::move(number)));
        case QType::Minute:
            return fn("toTime", fn("multiply", roundedInteger(std::move(number)), lit(Field(static_cast<UInt64>(60)))));
        default:
            call.unsupported("This cast to a temporal type");
    }
}

/// The count of the units of a temporal value in q, from its origin in q: the reverse of `numberToTemporal`.
/// It is an integer, except for a datetime, which is a count of days with a fraction.
ASTPtr temporalToNumber(ASTPtr value, QType type, const Call & call)
{
    auto scale = [] { return lit(Field(static_cast<UInt64>(9))); };
    switch (type)
    {
        case QType::Timestamp:
            return fn("minus", fn("toUnixTimestamp64Nano", fn("toDateTime64", std::move(value), scale(), utc())),
                fn("toUnixTimestamp64Nano", epochDateTime(9)));
        case QType::Datetime:
            return ratio(
                fn("minus", fn("toUnixTimestamp64Milli", fn("toDateTime64", std::move(value), lit(Field(static_cast<UInt64>(3))), utc())),
                    fn("toUnixTimestamp64Milli", epochDateTime(3))),
                lit(Field(static_cast<UInt64>(86'400'000))));
        case QType::Date:
            return fn("minus", fn("toInt64", fn("toDate32", std::move(value))), fn("toInt64", epochDate()));
        case QType::Month:
            return fn("dateDiff", lit(Field(String("month"))), epochDate(), fn("toDate32", std::move(value)));
        case QType::Timespan:
            return fn("toInt64", fn("multiply", fn("toDecimal128", std::move(value), scale()), lit(Field(static_cast<UInt64>(1'000'000'000)))));
        case QType::Time:
            return fn("toInt64", fn("multiply", fn("toDecimal128", std::move(value), scale()), lit(Field(static_cast<UInt64>(1000)))));
        case QType::Second:
            return fn("toInt64", std::move(value));
        case QType::Minute:
            return fn("intDiv", fn("toInt64", std::move(value)), lit(Field(static_cast<UInt64>(60))));
        default:
            call.unsupported("This cast from a temporal type");
    }
}

/// A conversion of a value to a type (one of `castTypeName`), with the nulls kept: a null of q is a null of every type,
/// and `CAST` would throw `CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN` with the default `cast_keep_nullable = 0`. The
/// conversion functions (`toInt32`) convert as `CAST` does, and keep a nullable type nullable.
ASTPtr castKeepingNulls(ASTPtr value, const String & target)
{
    auto scaled = [&](const char * function, UInt64 scale) { return fn(function, std::move(value), lit(Field(scale))); };
    if (target == "DateTime64(9, 'UTC')")
        return fn("toDateTime64", std::move(value), lit(Field(static_cast<UInt64>(9))), utc());
    if (target == "DateTime64(3, 'UTC')")
        return fn("toDateTime64", std::move(value), lit(Field(static_cast<UInt64>(3))), utc());
    if (target == "Time64(9)")
        return scaled("toTime64", 9);
    if (target == "Time64(3)")
        return scaled("toTime64", 3);
    static const std::unordered_set<String> plain = {
        "Bool", "UUID", "UInt8", "Int16", "Int32", "Int64", "Float32", "Float64", "String", "Date32", "Time"};
    if (!plain.contains(target))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type {} of a cast in the q dialect", target);
    return fn("to" + target, std::move(value));
}

QValue castValue(Call & call, const String & type_name, QValue value)
{
    /// The name of a temporal type (`` `date$x ``) is an accessor of a temporal value (the date of a timestamp), and it is
    /// the same cast as with the letter of the type (`"d"$x`) for a number, which counts the units of the type.
    bool number_to_type = !value.is_string && (!value.qtype || isNumberType(*value.qtype)) && castTypeName(type_name);
    if (auto access = accessor(type_name); access && !number_to_type)
    {
        QValue result = call.compiler.atomic(call.name, {value}, [&](const ASTs & asts) { return access->first(asts[0]); }, call.scope);
        /// The accessor determines the q type of its result: `` `year$2024.01.01 `` is an int, so `` (`year$2024.01.01)~2024h `` is false.
        result.setDeterminedQType(access->second);
        return result;
    }

    /// `` `$"abc" ``: a symbol from a string.
    if (type_name.empty() || type_name == "s" || type_name == "symbol" || type_name == "S" || type_name == "*")
    {
        QValue result = call.compiler.atomic(call.name, {value}, [](const ASTs & asts) { return fn("toString", asts[0]); }, call.scope);
        result.qtype = QType::Symbol;
        /// Like any cast, it gives the exact type of its target: `` (`$"abc")~"abc" `` is false.
        result.qtype_is_exact = true;
        return result;
    }

    /// Parsing from strings: `"J"$"42"`, `"D"$"2024.01.15"`.
    if (type_name.size() == 1 && type_name[0] >= 'A' && type_name[0] <= 'Z')
    {
        char code = static_cast<char>(type_name[0] - 'A' + 'a');
        std::function<ASTPtr(ASTPtr)> parse;
        auto q_date = [](ASTPtr x)
        {
            return fn("replaceRegexpOne", std::move(x), lit(Field(String(R"(^(\d{4})\.(\d{2})\.(\d{2})[DT]?)"))), lit(Field(String(R"(\1-\2-\3 )"))));
        };
        switch (code)
        {
            case 'b': parse = [](ASTPtr x) { return fn("in", x, fn("tuple", ASTs{lit(Field(String("1"))), lit(Field(String("t"))), lit(Field(String("T")))})); }; break;
            case 'h': parse = [](ASTPtr x) { return fn("toInt16OrNull", x); }; break;
            case 'i': parse = [](ASTPtr x) { return fn("toInt32OrNull", x); }; break;
            case 'j': parse = [](ASTPtr x) { return fn("toInt64OrNull", x); }; break;
            case 'e': parse = [](ASTPtr x) { return fn("toFloat32OrNull", x); }; break;
            case 'f': parse = [](ASTPtr x) { return fn("toFloat64OrNull", x); }; break;
            case 'd': parse = [=](ASTPtr x) { return fn("toDate32OrNull", fn("trimBoth", q_date(x))); }; break;
            case 'p': parse = [=](ASTPtr x) { return fn("toDateTime64OrNull", fn("trimBoth", q_date(x)), lit(Field(static_cast<UInt64>(9))), utc()); }; break;
            case 'z': parse = [=](ASTPtr x) { return fn("toDateTime64OrNull", fn("trimBoth", q_date(x)), lit(Field(static_cast<UInt64>(3))), utc()); }; break;
            case 'n': parse = [](ASTPtr x) { return fn("toTime64OrNull", fn("replaceRegexpOne", x, lit(Field(String("^0D"))), lit(Field(String("")))), lit(Field(static_cast<UInt64>(9)))); }; break;
            case 't': parse = [](ASTPtr x) { return fn("toTime64OrNull", x, lit(Field(static_cast<UInt64>(3)))); }; break;
            case 'u': case 'v': parse = [](ASTPtr x) { return fn("toTimeOrNull", x); }; break;
            case 'g': parse = [](ASTPtr x) { return fn("toUUIDOrNull", x); }; break;
            default: call.unsupported(fmt::format("Parsing strings as '{}'", type_name));
        }
        QValue result = call.compiler.atomic(call.name, {value}, [&](const ASTs & asts) { return parse(asts[0]); }, call.scope);
        result.is_string = false;
        result.qtype = castQType(String(1, code));
        result.qtype_is_exact = result.qtype.has_value();
        return result;
    }

    auto type = castTypeName(type_name);
    if (!type)
        call.fail(ErrorCodes::BAD_ARGUMENTS, fmt::format("unknown type '{}'", type_name));
    if ((type_name == "c" || type_name == "char") && (value.is_string || (value.qtype && isNumberType(*value.qtype) && value.qtype != QType::Boolean)))
    {
        /// A string is chars already, and a number is the code of a char: `` `char$42 `` is `"*"`, `"c"$65 66` is `"AB"`.
        QValue result = value;
        if (!value.is_string)
        {
            auto to_char = [](ASTPtr code) { return fn("char", fn("toUInt8", qRound(std::move(code)))); };
            /// The chars of a simple list make a string, which is one value here (see `QValue::is_string`), at any depth
            /// of a nested list and in each row of a column of lists: `"c"$(65 66;67 68)` is `("AB";"CD")`. So the
            /// cast is mapped over the lists of codes rather than over the codes.
            bool lists = value.depth > 0;
            QValue codes = value;
            if (lists)
                --codes.depth;
            String item = call.compiler.newLambdaParameter();
            result = call.compiler.atomic(call.name, {codes},
                [&](const ASTs & asts)
                {
                    if (!lists)
                        return to_char(asts[0]);
                    return fn("arrayStringConcat", fn("arrayMap", makeLambda({item}, to_char(ident(item))), asts[0]));
                },
                call.scope);
        }
        result.is_string = true;
        result.qtype = QType::Char;
        result.qtype_is_exact = true;
        return result;
    }
    if (*type == "String")
    {
        QValue result = call.compiler.atomic(call.name, {value}, [](const ASTs & asts) { return fn("toString", asts[0]); }, call.scope);
        result.qtype = QType::Symbol;
        /// Like any cast, it gives the exact type of its target: `` (`$"abc")~"abc" `` is false.
        result.qtype_is_exact = true;
        return result;
    }
    String target = *type;
    std::optional<QType> target_type = castQType(type_name);
    std::optional<QType> source_type = value.qtype;

    /// A conversion in q is not a `CAST` of ClickHouse: a number is rounded when it becomes an integer (`CAST` truncates),
    /// and a number that becomes a temporal value, or the other way round, counts the units of the type from 2000.01.01
    /// (`CAST` takes the seconds since 1970). The values without a known type are the results of arithmetic: numbers.
    bool from_number = !value.is_string && (!source_type || isNumberType(*source_type));
    bool from_temporal = source_type && isTemporalType(*source_type);
    bool to_integer = target_type && isIntegerType(*target_type);
    bool to_number = target_type && isNumberType(*target_type) && target_type != QType::Boolean;
    bool to_temporal = target_type && isTemporalType(*target_type);

    std::function<ASTPtr(ASTPtr)> convert;
    if (from_number && to_integer)
        convert = [&](ASTPtr x) { return castKeepingNulls(qRound(std::move(x)), target); };
    else if (from_number && to_temporal)
        convert = [&](ASTPtr x) { return numberToTemporal(std::move(x), *target_type, call); };
    else if (from_temporal && to_number)
        convert = [&](ASTPtr x)
        {
            ASTPtr count = temporalToNumber(std::move(x), *source_type, call);
            if (to_integer)
                count = qRound(std::move(count));
            return castKeepingNulls(std::move(count), target);
        };
    else
        convert = [&](ASTPtr x) { return castKeepingNulls(std::move(x), target); };

    QValue result = call.compiler.atomic(call.name, {value}, [&](const ASTs & asts) { return convert(asts[0]); }, call.scope);
    result.is_string = false;
    result.qtype = target_type;
    /// A cast gives exactly the type of ClickHouse of its target, whatever the source is.
    result.qtype_is_exact = target_type.has_value();
    return result;
}

QValue tableValue(QCompiler & compiler, ASTPtr query, Names keys = {})
{
    return compiler.makeTable(std::move(query), std::move(keys));
}

/// A select of all the columns of a table, with the given changes.
QSelectBuilder selectColumns(const QTable & table)
{
    QSelectBuilder builder;
    builder.from = table.table_expression;
    for (const auto & column : table.columns)
        builder.select.push_back(ident(column.name));
    return builder;
}

bool hasColumn(const QTable & table, const String & name)
{
    for (const auto & column : table.columns)
        if (column.name == name)
            return true;
    return false;
}

/// Whether a column of a table holds symbols: strings that are not lists of chars.
bool isSymbolColumn(const QTable & table, const String & name)
{
    auto column = table.columns.tryGetByName(name);
    bool is_string = false;
    return column && arrayDepth(column->type, is_string) == 0 && is_string
        && !(table.qtypes.contains(name) && table.qtypes.at(name) == QType::Char);
}

/// The null of a column of a table for a row that has no value in it (a row of a join without a match): the null of
/// a symbol is an empty string, not a `NULL`.
ASTPtr nullOfColumn(const QTable & table, const String & name)
{
    return isSymbolColumn(table, name) ? lit(Field(String())) : lit(Field());
}

/// The first `count` rows of a table (or the last ones, if `count` is negative).
QValue takeRows(Call & call, const QValue & count, const QTable & table)
{
    auto n = constantInt(count);
    if (n && *n < 0)
    {
        QSelectBuilder numbered;
        numbered.from = table.table_expression;
        numbered.select.push_back(make_intrusive<ASTAsterisk>());
        numbered.select.push_back(withAlias(fn("rowNumberInAllBlocks", ASTs{}), "__qrow"));
        QSelectBuilder counted;
        counted.from = makeSubqueryTableExpression(numbered.build());
        counted.select.push_back(make_intrusive<ASTAsterisk>());
        auto total = make_intrusive<ASTFunction>();
        total->name = "count";
        total->arguments = makeExpressionList({});
        total->children.push_back(total->arguments);
        call.compiler.windowize(total, {}, nullptr);
        counted.select.push_back(withAlias(call.compiler.windowize(total, {}, nullptr), "__qcount"));
        counted.order_by.emplace_back(ident("__qrow"), false);
        QSelectBuilder result;
        result.from = makeSubqueryTableExpression(counted.build());
        for (const auto & column : table.columns)
            result.select.push_back(ident(column.name));
        result.where = fn("greaterOrEquals", ident("__qrow"), fn("minus", ident("__qcount"), lit(Field(-*n))));
        result.order_by.emplace_back(ident("__qrow"), false);
        return tableValue(call.compiler, result.build(), table.keys);
    }

    const QValue & limit = count;
    if (limit.depth == 1)
    {
        /// `select[10 20]` or `10 20#t`: the offset and the count.
        QSelectBuilder builder = selectColumns(table);
        builder.offset = fn("arrayElement", limit.ast, one());
        builder.limit = fn("arrayElement", limit.ast, lit(Field(static_cast<UInt64>(2))));
        return tableValue(call.compiler, builder.build(), table.keys);
    }
    QSelectBuilder builder = selectColumns(table);
    builder.limit = limit.ast;
    return tableValue(call.compiler, builder.build(), table.keys);
}

QValue sortTable(Call & call, const Strings & columns, const QTable & table, bool descending)
{
    /// The rows that are equal in the columns keep their order, as in q: the number of the row is the last key of
    /// the sorting. (And being a key, it is calculated before the sorting.)
    QSelectBuilder numbered;
    numbered.from = table.table_expression;
    numbered.select.push_back(make_intrusive<ASTAsterisk>());
    numbered.select.push_back(withAlias(fn("rowNumberInAllBlocks", ASTs{}), "__qrow"));

    QSelectBuilder builder;
    builder.from = makeSubqueryTableExpression(numbered.build());
    for (const auto & column : table.columns)
        builder.select.push_back(ident(column.name));
    for (const auto & column : columns)
    {
        if (!hasColumn(table, column))
            call.fail(ErrorCodes::UNKNOWN_IDENTIFIER, fmt::format("unknown column '{}'", column));
        builder.order_by.emplace_back(ident(column), descending);
    }
    builder.order_by.emplace_back(ident("__qrow"), false);
    return tableValue(call.compiler, builder.build(), table.keys);
}

ASTPtr unionAll(const ASTs & selects)
{
    auto result = make_intrusive<ASTSelectWithUnionQuery>();
    ASTs list;
    for (const auto & select : selects)
    {
        const auto & union_query = select->as<ASTSelectWithUnionQuery &>();
        for (const auto & child : union_query.list_of_selects->children)
            list.push_back(child);
    }
    result->list_of_selects = makeExpressionList(std::move(list));
    result->children.push_back(result->list_of_selects);
    result->union_mode = SelectUnionMode::UNION_ALL;
    for (size_t i = 1; i < result->list_of_selects->children.size(); ++i)
        result->list_of_modes.push_back(SelectUnionMode::UNION_ALL);
    return result;
}

QValue upsertKeyedTables(Call & call, const QTable & left, const QTable & right, bool fill);

/// The rows of two selects of the columns `names`, those of the first one before those of the second one, each in its
/// order. `UNION ALL` does not keep the order of its parts when the query runs in several threads, so the rows are
/// numbered in each part and ordered by the part and the number.
ASTPtr orderedUnion(QSelectBuilder first, QSelectBuilder second, const Names & names)
{
    ASTs selects;
    UInt64 part = 0;
    for (auto * builder : {&first, &second})
    {
        builder->select.push_back(withAlias(fn("rowNumberInAllBlocks", ASTs{}), "__qrow"));
        builder->select.push_back(withAlias(lit(Field(part)), "__qpart"));
        ++part;
        selects.push_back(builder->build());
    }
    QSelectBuilder outer;
    outer.from = makeSubqueryTableExpression(unionAll(selects));
    for (const auto & name : names)
        outer.select.push_back(ident(name));
    outer.order_by.emplace_back(ident("__qpart"), false);
    outer.order_by.emplace_back(ident("__qrow"), false);
    return outer.build();
}

/// `t1,t2`: the rows of both tables. Of two keyed tables, the records of the right one update the ones of the left one
/// with the same keys, and the others are added.
QValue appendTables(Call & call, const QTable & left, const QTable & right)
{
    QSelectBuilder first = selectColumns(left);
    QSelectBuilder second;
    second.from = right.table_expression;
    for (const auto & column : left.columns)
    {
        if (!hasColumn(right, column.name))
            call.fail(ErrorCodes::TYPE_MISMATCH, fmt::format("the tables have different columns ('{}')", column.name));
        second.select.push_back(ident(column.name));
    }
    if (left.columns.size() != right.columns.size())
        call.fail(ErrorCodes::TYPE_MISMATCH, "the tables have different columns");
    if (!left.keys.empty() && !right.keys.empty())
        return upsertKeyedTables(call, left, right, false);
    Names names;
    for (const auto & column : left.columns)
        names.push_back(column.name);
    return tableValue(call.compiler, orderedUnion(std::move(first), std::move(second), names), left.keys);
}

/// `t1 uj t2`: the rows of both tables, with the union of the columns. Of two keyed tables, the records of the right one
/// update the ones of the left one with the same keys, and the others are added. `ujf` (`fill`) does not update a value
/// with a null.
QValue unionJoin(Call & call, const QTable & left, const QTable & right, bool fill)
{
    if (!left.keys.empty() && !right.keys.empty())
        return upsertKeyedTables(call, left, right, fill);

    Names names;
    for (const auto & column : left.columns)
        names.push_back(column.name);
    for (const auto & column : right.columns)
        if (!hasColumn(left, column.name))
            names.push_back(column.name);

    QSelectBuilder first;
    first.from = left.table_expression;
    QSelectBuilder second;
    second.from = right.table_expression;
    for (const auto & name : names)
    {
        /// The null of an absent column is the null of its type in the other table: `''` for a symbol column.
        first.select.push_back(hasColumn(left, name) ? ident(name) : withAlias(nullOfColumn(right, name), name));
        second.select.push_back(hasColumn(right, name) ? ident(name) : withAlias(nullOfColumn(left, name), name));
    }
    return tableValue(call.compiler, orderedUnion(std::move(first), std::move(second), names), left.keys);
}

enum class QJoinKind : uint8_t
{
    Left,
    Inner,
    Equi,
    AsOf,
};

/// Joins two tables on the key columns. The columns of the right table that are also in the left one replace them where the rows match.
/// `asof_key_from_right`: the last key of an as-of join is taken from the matched row of the right table as well (`aj0`).
/// `fill`: a null of the right table does not replace the value of the left table (`ljf`, `ijf`).
/// The select has the columns `names` and the number of the row of the left table, `__qrow`: the order of the rows of a
/// join is not that of the left table, depending on the algorithm of the join, and the rows of q keep it.
QSelectBuilder buildJoin(Call & call, QJoinKind kind, const QTable & left, const QTable & right, const Names & keys,
    bool asof_key_from_right, bool fill, Names & names)
{
    if (keys.empty())
        call.fail(ErrorCodes::BAD_ARGUMENTS, "the right table must be a keyed table");
    for (const auto & key : keys)
    {
        if (!hasColumn(left, key) || !hasColumn(right, key))
            call.fail(ErrorCodes::UNKNOWN_IDENTIFIER, fmt::format("the key column '{}' is not in both tables", key));
    }

    const String left_alias = "__ql";
    const String right_alias = "__qr";
    const String match = "__qmatch";

    QSelectBuilder right_marked = selectColumns(right);
    right_marked.select.push_back(withAlias(lit(Field(static_cast<UInt64>(1))), match));

    QSelectBuilder left_numbered = selectColumns(left);
    left_numbered.select.push_back(withAlias(fn("rowNumberInAllBlocks", ASTs{}), "__qrow"));

    QSelectBuilder builder;
    builder.from = makeSubqueryTableExpression(left_numbered.build(), left_alias);

    auto table_join = make_intrusive<ASTTableJoin>();
    switch (kind)
    {
        case QJoinKind::Left:
            table_join->kind = JoinKind::Left;
            table_join->strictness = JoinStrictness::Any;
            break;
        case QJoinKind::Inner:
            /// Every matching row of the left table is kept, even when its key repeats, with the first matching row of
            /// the right table. `INNER ANY JOIN` would also keep only one row of the left table for each key, so this is
            /// a `LEFT ANY JOIN` without the rows that do not match (see below).
            table_join->kind = JoinKind::Left;
            table_join->strictness = JoinStrictness::Any;
            break;
        case QJoinKind::Equi:
            table_join->kind = JoinKind::Inner;
            table_join->strictness = JoinStrictness::All;
            break;
        case QJoinKind::AsOf:
            table_join->kind = JoinKind::Left;
            table_join->strictness = JoinStrictness::Asof;
            break;
    }

    ASTs conditions;
    for (size_t i = 0; i < keys.size(); ++i)
    {
        /// The keys are matched by the rules of q: a null key matches a null key.
        bool asof_key = kind == QJoinKind::AsOf && i + 1 == keys.size();
        conditions.push_back(fn(asof_key ? "greaterOrEquals" : "isNotDistinctFrom", qualified(left_alias, keys[i]), qualified(right_alias, keys[i])));
    }
    ASTPtr condition = conditions.size() == 1 ? conditions[0] : fn("and", conditions);
    table_join->on_expression = condition;
    table_join->children.push_back(condition);
    builder.joins.emplace_back(makeSubqueryTableExpression(right_marked.build(), right_alias), table_join);

    std::unordered_set<String> key_set(keys.begin(), keys.end());
    ASTPtr matched = fn("equals", qualified(right_alias, match), one());
    if (kind == QJoinKind::Inner)
        builder.where = cloneForQuery(matched);
    for (const auto & column : left.columns)
    {
        /// The keys are equal in the matched rows, except the last key of an as-of join: the matched row of the right
        /// table is the last one that is not after the row of the left table. `aj` keeps the value of the left table,
        /// and `aj0` takes the one of the matched row.
        bool from_left = key_set.contains(column.name) && !(asof_key_from_right && column.name == keys.back());
        if (!from_left && hasColumn(right, column.name))
        {
            ASTPtr replace = cloneForQuery(matched);
            if (fill)
            {
                /// A null of the right table does not replace the value: an empty string is the null of a symbol.
                bool symbol = isSymbolColumn(right, column.name);
                replace = fn("and", replace, fn("not", isQNull(qualified(right_alias, column.name), symbol)));
            }
            builder.select.push_back(withAlias(fn("if", replace, qualified(right_alias, column.name), qualified(left_alias, column.name)), column.name));
        }
        else
            builder.select.push_back(withAlias(qualified(left_alias, column.name), column.name));
    }
    for (const auto & column : right.columns)
    {
        if (hasColumn(left, column.name))
            continue;
        if (kind == QJoinKind::Left || kind == QJoinKind::AsOf)
            builder.select.push_back(withAlias(fn("if", matched, qualified(right_alias, column.name), nullOfColumn(right, column.name)), column.name));
        else
            builder.select.push_back(withAlias(qualified(right_alias, column.name), column.name));
    }
    names.clear();
    for (const auto & column : builder.select)
        names.push_back(column->tryGetAlias());
    builder.select.push_back(withAlias(qualified(left_alias, "__qrow"), "__qrow"));
    return builder;
}

/// Joins two tables on the key columns, see `buildJoin`. The rows are in the order of the left table.
QValue joinTables(Call & call, QJoinKind kind, const QTable & left, const QTable & right, const Names & keys,
    bool asof_key_from_right = false, bool fill = false)
{
    Names names;
    QSelectBuilder joined = buildJoin(call, kind, left, right, keys, asof_key_from_right, fill, names);
    QSelectBuilder outer;
    outer.from = makeSubqueryTableExpression(joined.build());
    for (const auto & name : names)
        outer.select.push_back(ident(name));
    outer.order_by.emplace_back(ident("__qrow"), false);
    return tableValue(call.compiler, outer.build(), left.keys);
}

/// The rows of the right table whose keys are not in the left table, with the columns `names` (nulls for the ones that
/// the right table does not have), and the number of the row of the right table, `__qrow`.
QSelectBuilder rowsWithNewKeys(const QTable & left, const QTable & right, const Names & keys, const Names & names)
{
    const String left_alias = "__ql";
    const String right_alias = "__qr";
    const String match = "__qmatch";

    QSelectBuilder left_keys;
    left_keys.from = left.table_expression;
    for (const auto & key : keys)
        left_keys.select.push_back(ident(key));
    left_keys.select.push_back(withAlias(lit(Field(static_cast<UInt64>(1))), match));

    QSelectBuilder right_numbered = selectColumns(right);
    right_numbered.select.push_back(withAlias(fn("rowNumberInAllBlocks", ASTs{}), "__qrow"));

    QSelectBuilder builder;
    builder.from = makeSubqueryTableExpression(right_numbered.build(), right_alias);

    auto table_join = make_intrusive<ASTTableJoin>();
    table_join->kind = JoinKind::Left;
    table_join->strictness = JoinStrictness::Any;
    ASTs conditions;
    for (const auto & key : keys)
        conditions.push_back(fn("isNotDistinctFrom", qualified(right_alias, key), qualified(left_alias, key)));
    ASTPtr condition = conditions.size() == 1 ? conditions[0] : fn("and", conditions);
    table_join->on_expression = condition;
    table_join->children.push_back(condition);
    builder.joins.emplace_back(makeSubqueryTableExpression(left_keys.build(), left_alias), table_join);

    /// The flag of a row without a match is the default or a null, depending on `join_use_nulls`.
    builder.where = fn("notEquals", fn("ifNull", qualified(left_alias, match), lit(Field(static_cast<UInt64>(0)))), one());
    for (const auto & name : names)
        builder.select.push_back(withAlias(hasColumn(right, name) ? qualified(right_alias, name) : nullOfColumn(left, name), name));
    builder.select.push_back(withAlias(qualified(right_alias, "__qrow"), "__qrow"));
    return builder;
}

/// Two keyed tables in `uj` or `,`: the upsert of q. The records of the right table update the records of the left
/// table with the same keys (the columns that only the left table has keep their values), and the records with the
/// other keys are added after them. `fill`: a null of the right table does not replace the value (`ujf`).
QValue upsertKeyedTables(Call & call, const QTable & left, const QTable & right, bool fill)
{
    if (left.keys != right.keys)
        call.fail(ErrorCodes::TYPE_MISMATCH, "the keyed tables have different keys");
    Names names;
    QSelectBuilder updated = buildJoin(call, QJoinKind::Left, left, right, left.keys, false, fill, names);

    /// `UNION ALL` does not keep the order of its parts, so the rows are ordered by the part and the row in it.
    std::vector<QSelectBuilder> parts{std::move(updated), rowsWithNewKeys(left, right, left.keys, names)};
    ASTs selects;
    for (size_t i = 0; i < parts.size(); ++i)
    {
        parts[i].select.push_back(withAlias(lit(Field(static_cast<UInt64>(i))), "__qpart"));
        selects.push_back(parts[i].build());
    }
    QSelectBuilder outer;
    outer.from = makeSubqueryTableExpression(unionAll(selects));
    for (const auto & name : names)
        outer.select.push_back(ident(name));
    outer.order_by.emplace_back(ident("__qpart"), false);
    outer.order_by.emplace_back(ident("__qrow"), false);
    return tableValue(call.compiler, outer.build(), left.keys);
}

/// The values of a table literal for `meta`.
QValue metaTable(Call & call, const QTable & table)
{
    ASTs names;
    ASTs types;
    ASTs foreign;
    ASTs attributes;
    for (const auto & column : table.columns)
    {
        names.push_back(lit(Field(column.name)));
        bool is_string = false;
        size_t depth = arrayDepth(column.type, is_string);
        /// A month is a `Date32` like a date, and a minute is a `Time` like a second: the table keeps their q types.
        auto qtype = dataTypeToQType(column.type);
        if (auto it = table.qtypes.find(column.name); it != table.qtypes.end())
            qtype = it->second;
        char code = qtype ? qTypeChar(*qtype) : ' ';
        if (is_string && depth == 0 && qtype == QType::Symbol)
            code = 's';
        /// A string is a list of chars.
        if (is_string && depth == 0 && qtype == QType::Char)
            code = 'C';
        if (depth == 1)
            code = static_cast<char>(toupper(code));
        types.push_back(lit(Field(String(1, code))));
        foreign.push_back(lit(Field(String())));
        attributes.push_back(lit(Field(String())));
    }
    QSelectBuilder inner;
    inner.select.push_back(withAlias(fn("array", names), "c"));
    inner.select.push_back(withAlias(fn("array", types), "t"));
    inner.select.push_back(withAlias(fn("array", foreign), "f"));
    inner.select.push_back(withAlias(fn("array", attributes), "a"));
    QSelectBuilder outer;
    outer.from = makeSubqueryTableExpression(inner.build());
    outer.select = {ident("c"), ident("t"), ident("f"), ident("a")};
    outer.array_join = {ident("c"), ident("t"), ident("f"), ident("a")};
    return tableValue(call.compiler, outer.build(), {"c"});
}

QValue countValue(Call & call)
{
    call.expectArgs(1);
    if (call.arg(0).kind == QValueKind::Table)
    {
        QSelectBuilder builder;
        builder.from = call.arg(0).table->table_expression;
        builder.select.push_back(fn("count", ASTs{}));
        QValue result = QCompiler::scalar(make_intrusive<ASTSubquery>(builder.build()));
        result.setDeterminedQType(QType::Long);
        return result;
    }
    if (call.arg(0).kind == QValueKind::Dictionary)
    {
        /// The count of a dictionary is a long, like any count: `` (count `a`b!1 2)~2h `` is false.
        QValue result = QCompiler::scalar(fn("length", call.arg(0).dictionary->first.ast));
        result.setDeterminedQType(QType::Long);
        return result;
    }
    QValue result = aggregate(call, [](ASTPtr) { return fn("count", ASTs{}); }, [](ASTPtr list) { return fn("length", std::move(list)); }, true, QType::Long);
    /// The count of the outer items is an atom, also for a list of lists: `count count (1 2;3 4)` is 1.
    result.depth = 0;
    result.qtype_is_exact = true;
    return result;
}

QValue firstOrLast(Call & call, bool first)
{
    call.expectArgs(1);
    if (call.arg(0).kind == QValueKind::Table)
        return takeRows(call, QCompiler::scalar(lit(Field(static_cast<Int64>(first ? 1 : -1)))), *call.arg(0).table);
    QValue value = call.scalarArg(0);
    if (value.kind == QValueKind::Scalar && value.is_string && value.depth == 0)
    {
        QValue result = value;
        result.ast = first ? fn("substring", value.ast, one(), one()) : fn("substring", value.ast, lit(Field(static_cast<Int64>(-1))), one());
        return result;
    }
    if (value.kind == QValueKind::Column && call.scope)
        call.scope->uses_row_number = true;
    /// The first item of nothing is the null of the type of the items in q. A string or a list has no null in q
    /// other than the empty one, and that is what the default value is.
    /// The null of a symbol is an empty string, which is the default value as well.
    bool null_if_empty = !value.is_string && !isSymbol(value) && (value.kind == QValueKind::Column ? value.depth == 0 : value.depth == 1);
    QValue result = aggregate(call,
        [&](ASTPtr column)
        {
            ASTPtr picked = QCompiler::pickFromColumn(first ? "argMin" : "argMax", std::move(column), ident("__qrow"));
            if (!null_if_empty)
                return picked;
            return fn("if", fn("equals", fn("count", ASTs{}), lit(Field(static_cast<UInt64>(0)))), lit(Field()), picked);
        },
        [&](ASTPtr list)
        {
            return fn(null_if_empty ? "arrayElementOrNull" : "arrayElement", std::move(list), lit(Field(static_cast<Int64>(first ? 1 : -1))));
        });
    result.is_string = value.is_string;
    /// An item of a list has the q type of the list: exact for a list of literals. A column has no exact q type.
    result.qtype_is_exact = value.kind != QValueKind::Column && value.qtype_is_exact && result.qtype;
    return result;
}

/// The values of a column as a list: a column of a q-sql template is a list (one per group).
/// It takes the column itself, not the arguments of the call, so that it suits the functions of two arguments as well.
QValue columnToList(Call & call, const QValue & column)
{
    if (column.depth > 0)
        call.unsupported("This function of a column of lists");
    QValue result = QCompiler::scalar(call.compiler.collectColumn(call.compiler.columnForAggregation(column, call.scope)), 1);
    result.aggregated = true;
    result.qtype = column.qtype;
    /// The items of a column of strings are strings: `exec count each distinct s from ([] s:("abc";"de"))` is `3 2`.
    result.is_string = column.is_string;
    return result;
}

/// The list functions that make a list per group from a column (`distinct`, `asc`, ...).
/// `returns_items`: the result is made of the items of the list (`distinct`, `asc`), not of indices (`iasc`).
QValue listFunction(Call & call, const std::function<ASTPtr(ASTPtr)> & over_list, bool returns_items = true)
{
    call.expectArgs(1);
    QValue value = call.scalarArg(0);
    if (value.kind == QValueKind::Column)
    {
        QValue result = columnToList(call, value);
        result.ast = over_list(result.ast);
        return result;
    }
    /// A string is a list of characters, although it has no depth: `distinct "abac"` is "abc", and `iasc "bac"` is
    /// `1 0 2`. The function takes the list of its characters, and the characters it gives make a string again.
    if (value.is_string && value.depth == 0)
    {
        ASTPtr list = over_list(fn("splitByString", lit(Field(String())), value.ast));
        QValue result = value;
        if (returns_items)
        {
            result.ast = fn("arrayStringConcat", std::move(list));
            return result;
        }
        result.ast = std::move(list);
        result.depth = 1;
        result.is_string = false;
        return result;
    }
    if (value.depth == 0)
        return value;
    QValue result = value;
    result.ast = over_list(value.ast);
    return result;
}

QValue joinValues(Call & call)
{
    call.expectArgs(2);
    QValue & left = call.arg(0);
    QValue & right = call.arg(1);
    if (left.kind == QValueKind::Table && right.kind == QValueKind::Table)
        return appendTables(call, *left.table, *right.table);

    QValue a = call.scalarArg(0);
    QValue b = call.scalarArg(1);
    if (a.kind == QValueKind::Column || b.kind == QValueKind::Column)
        call.unsupported("Joining columns (use a list per row with 'enlist' or join tables)");

    if (a.is_string && b.is_string && a.depth == 0 && b.depth == 0)
    {
        QValue result = a;
        result.ast = fn("concat", a.ast, b.ast);
        result.aggregated = a.aggregated || b.aggregated;
        return result;
    }

    size_t depth = std::max<size_t>({1, a.depth, b.depth});
    auto lift = [&](QValue value)
    {
        while (value.depth + 1 < depth + (value.depth == 0 ? 0 : 1) && value.depth < depth)
        {
            if (value.depth + 1 == depth || value.depth == 0)
            {
                value.ast = fn("array", value.ast);
                value.depth += 1;
                if (value.depth == depth)
                    break;
            }
            else
                break;
        }
        if (value.depth < depth)
        {
            value.ast = fn("array", value.ast);
            value.depth += 1;
        }
        return value;
    };
    a = lift(a);
    b = lift(b);
    if (a.depth != b.depth)
        call.unsupported("Joining lists of different depths");
    QValue result = QCompiler::scalar(fn("arrayConcat", a.ast, b.ast), depth);
    result.aggregated = a.aggregated || b.aggregated;
    result.qtype = a.qtype == b.qtype ? a.qtype : std::nullopt;
    /// The join of two lists of the same exact q type has that type: `(1h,2h)~1 2` is false, as the shorts are not longs.
    result.qtype_is_exact = result.qtype && a.qtype_is_exact && b.qtype_is_exact;
    /// The items of the joined lists of strings are strings: `count each ("abc";"de"),("f";"gh")` is `3 2 1 2`.
    result.is_string = a.is_string && b.is_string;
    return result;
}

QValue takeValue(Call & call)
{
    call.expectArgs(2);
    if (call.arg(1).kind == QValueKind::Table)
    {
        if (auto columns = constantSymbols(call.arg(0)); columns && call.arg(0).qtype == QType::Symbol)
        {
            /// `` `a`b#t ``: the columns of a table.
            const QTable & table = *call.arg(1).table;
            QSelectBuilder builder;
            builder.from = table.table_expression;
            for (const auto & column : *columns)
            {
                if (!hasColumn(table, column))
                    call.fail(ErrorCodes::UNKNOWN_IDENTIFIER, fmt::format("unknown column '{}'", column));
                builder.select.push_back(ident(column));
            }
            return tableValue(call.compiler, builder.build());
        }
        return takeRows(call, call.scalarArg(0), *call.arg(1).table);
    }

    QValue count = call.scalarArg(0);
    QValue value = call.scalarArg(1);
    if (count.depth != 0)
        call.unsupported("Reshaping");
    auto n = constantInt(count);

    if (value.kind == QValueKind::Column)
    {
        /// `2#x`: the items are taken from the list of the column.
        QValue list = columnToList(call, value);
        call.args = {count, list};
        return takeValue(call);
    }

    /// The number of the items taken. A negative count takes them from the end. The items repeat when there are fewer
    /// of them than taken, in both directions: `5#1 2` is `1 2 1 2 1`, and `-5#1 2` is `2 1 2 1 2`, the last five items
    /// of the repeated list.
    if (n && *n == std::numeric_limits<Int64>::min())
        call.fail(ErrorCodes::BAD_ARGUMENTS, "the count is too large");
    ASTPtr size = n ? lit(Field(static_cast<UInt64>(*n < 0 ? -*n : *n))) : fn("abs", count.ast);
    auto from_the_end = [&](ASTPtr if_negative, ASTPtr otherwise)
    {
        if (n)
            return *n < 0 ? if_negative : otherwise;
        return fn("if", fn("less", count.ast, lit(Field(static_cast<UInt64>(0)))), if_negative, otherwise);
    };

    if (value.is_string && value.depth == 0)
    {
        /// The string repeated to have at least `size` characters, and its first or last `size` characters.
        ASTPtr length = fn("length", value.ast);
        ASTPtr repeated = fn("repeat", value.ast, fn("toUInt64", fn("intDivOrZero", fn("plus", size, fn("minus", length, one())), length)));
        QValue result = value;
        result.ast = from_the_end(
            fn("substring", repeated, fn("plus", fn("minus", fn("length", repeated), size), one()), size),
            fn("substring", repeated, one(), size));
        result.aggregated |= count.aggregated;
        return result;
    }

    if (value.depth == 0)
    {
        QValue result = QCompiler::scalar(fn("arrayWithConstant", size, value.ast), 1);
        result.qtype = value.qtype;
        result.qtype_is_exact = value.qtype_is_exact;
        result.aggregated = value.aggregated || count.aggregated;
        return result;
    }

    /// The item at `(start + index) % length`, where `start` is zero, or for a negative count the first of the last
    /// `size` items of the repeated list: `(length - size % length) % length`.
    QValue result = value;
    String index = call.compiler.newLambdaParameter();
    ASTPtr length = fn("length", value.ast);
    ASTPtr zero = lit(Field(static_cast<UInt64>(0)));
    ASTPtr start = from_the_end(fn("moduloOrZero", fn("minus", length, fn("moduloOrZero", size, length)), length), zero);
    ASTPtr taken = fn("arrayMap",
        makeLambda({index}, fn("arrayElement", value.ast, fn("plus", fn("moduloOrZero", fn("plus", ident(index), start), length), one()))),
        fn("range", size));
    /// The items taken from an empty list are nulls: `3#0#1` is `0N 0N 0N`. The null of a symbol is an empty string, and
    /// a list cannot be `NULL`, so the items of those (and of a list of strings) are the default values: an empty string
    /// and an empty list.
    bool null_is_default = value.qtype == QType::Symbol || value.is_string || value.depth > 1;
    String null_index = call.compiler.newLambdaParameter();
    ASTPtr nulls = fn("arrayMap",
        makeLambda({null_index}, fn(null_is_default ? "arrayElement" : "arrayElementOrNull", value.ast, one())), fn("range", size));
    result.ast = fn("if", fn("empty", value.ast), nulls, taken);
    result.aggregated |= count.aggregated;
    return result;
}

QValue dropValue(Call & call)
{
    call.expectArgs(2);
    if (call.arg(1).kind == QValueKind::Table)
    {
        const QTable & table = *call.arg(1).table;
        QSelectBuilder builder = selectColumns(table);
        builder.offset = call.scalarArg(0).ast;
        builder.limit = lit(Field(std::numeric_limits<UInt64>::max() / 2));
        return tableValue(call.compiler, builder.build(), table.keys);
    }
    QValue count = call.scalarArg(0);
    QValue value = call.scalarArg(1);
    if (count.depth != 0 || value.kind == QValueKind::Column)
        call.unsupported("This form of drop");
    auto n = constantInt(count);
    QValue result = value;
    if (value.depth == 0 && !value.is_string)
        call.unsupported("Dropping from an atom");

    /// A string and a list are sliced alike: `substring` and `arraySlice` take the same arguments.
    const String slice = value.depth == 0 ? "substring" : "arraySlice";
    /// A negative count drops the trailing items: the leading `length + count` ones are kept.
    auto drop_trailing = [&](ASTPtr length_kept)
    {
        return fn(slice, value.ast, one(), fn("greatest", std::move(length_kept), lit(Field(static_cast<Int64>(0)))));
    };
    auto drop_leading = [&] { return fn(slice, value.ast, fn("plus", count.ast, one())); };

    if (n)
    {
        if (*n < 0)
            result.ast = drop_trailing(fn("minus", fn("length", value.ast), lit(Field(-*n))));
        else
            result.ast = drop_leading();
    }
    else
    {
        /// The count is known only when the query runs, like `n _ x` with `n:0-1`.
        result.ast = fn("if", fn("less", count.ast, lit(Field(static_cast<Int64>(0)))),
            drop_trailing(fn("plus", fn("toInt64", fn("length", value.ast)), count.ast)),
            drop_leading());
    }
    result.aggregated |= count.aggregated;
    return result;
}

QValue keyTable(Call & call, const Strings & keys, const QTable & table)
{
    /// The key columns move to the front.
    QSelectBuilder builder;
    builder.from = table.table_expression;
    for (const auto & key : keys)
    {
        if (!hasColumn(table, key))
            call.fail(ErrorCodes::UNKNOWN_IDENTIFIER, fmt::format("unknown column '{}'", key));
        builder.select.push_back(ident(key));
    }
    std::unordered_set<String> key_set(keys.begin(), keys.end());
    for (const auto & column : table.columns)
        if (!key_set.contains(column.name))
            builder.select.push_back(ident(column.name));
    return tableValue(call.compiler, builder.build(), Names(keys.begin(), keys.end()));
}

QValue bangValue(Call & call)
{
    call.expectArgs(2);
    if (call.arg(1).kind == QValueKind::Table)
    {
        auto n = constantInt(call.arg(0));
        if (!n || *n < 0)
            call.unsupported("This form of '!' with a table");
        const QTable & table = *call.arg(1).table;
        if (static_cast<size_t>(*n) > table.columns.size())
            call.fail(ErrorCodes::BAD_ARGUMENTS, "too many key columns");
        Strings keys;
        for (const auto & column : table.columns)
        {
            if (keys.size() >= static_cast<size_t>(*n))
                break;
            keys.push_back(column.name);
        }
        auto result = std::make_shared<QTable>(table);
        result->keys = Names(keys.begin(), keys.end());
        QValue value = call.arg(1);
        value.table = std::move(result);
        return value;
    }

    QValue keys = call.scalarArg(0);
    QValue values = call.scalarArg(1);
    if (keys.kind != QValueKind::Scalar || values.kind != QValueKind::Scalar || keys.depth == 0)
    {
        if (keys.depth == 0 && values.depth == 0 && keys.kind == QValueKind::Scalar && values.kind == QValueKind::Scalar)
        {
            /// `` `a!1 ``: a dictionary of one item.
            keys.ast = fn("array", keys.ast);
            keys.depth = 1;
            values.ast = fn("array", values.ast);
            values.depth = 1;
        }
        else
            call.unsupported("This form of '!'");
    }
    if (values.depth == 0)
    {
        values.ast = fn("arrayWithConstant", fn("length", keys.ast), values.ast);
        values.depth = 1;
    }
    else
    {
        /// The keys and the values must have the same count, as in q, or a lookup of a key without a value would give
        /// the default of the type: `1 2!enlist 10` is an error. The counts of literals are checked here, and the other
        /// lists are checked when the dictionary is used, without touching the literals (`flip` needs them as they are).
        auto static_length = [](const QValue & list) -> std::optional<size_t>
        {
            if (const auto * function = list.ast->as<ASTFunction>(); function && function->name == "array")
                return function->arguments->children.size();
            if (const auto * literal = list.ast->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::Array)
                return literal->value.safeGet<Array>().size();
            return std::nullopt;
        };
        auto keys_length = static_length(keys);
        auto values_length = static_length(values);
        if (keys_length && values_length)
        {
            if (*keys_length != *values_length)
                call.fail(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                    fmt::format("the dictionary has {} keys and {} values ('length)", *keys_length, *values_length));
        }
        else
        {
            ASTPtr check = fn("throwIf", fn("notEquals", fn("length", keys.ast), fn("length", values.ast)),
                lit(Field(String("The keys and the values of a dictionary have different counts in the q dialect ('length)"))));
            ASTPtr keys_ast = keys.ast;
            ASTPtr values_ast = values.ast;
            keys.ast = fn("arraySlice", keys_ast, fn("plus", one(), check));
            values.ast = fn("arraySlice", values_ast, fn("plus", one(), check->clone()));
        }
    }
    QValue result;
    result.kind = QValueKind::Dictionary;
    result.dictionary = std::make_shared<std::pair<QValue, QValue>>(keys, values);
    return result;
}

QValue castOrCond(Call & call)
{
    if (call.args.size() >= 3)
    {
        /// `$[c;a;b]`, `$[c1;a1;c2;a2;else]`.
        ASTs asts;
        QValues values;
        for (size_t i = 0; i < call.args.size(); ++i)
            values.push_back(call.scalarArg(i));
        /// A condition is true when it is not zero, as in q: `$[1+0;a;b]` is `a`. A null is not zero.
        QValue result = call.compiler.atomic(call.name, values,
            [](const ASTs & items)
            {
                ASTs arguments = items;
                for (size_t i = 0; i + 1 < arguments.size(); i += 2)
                    arguments[i] = fn("ifNull", fn("notEquals", arguments[i], lit(Field(static_cast<UInt64>(0)))), one());
                return fn("multiIf", arguments);
            },
            call.scope);

        /// The result has the q type of the branches when they all have the same one: a month stays a month, and a minute
        /// stays a minute, which their types in ClickHouse (a `Date32` and a `Time`) do not tell.
        std::vector<const QValue *> branches;
        for (size_t i = 1; i < values.size(); i += 2)
            branches.push_back(&values[i]);
        if (values.size() % 2 == 1)
            branches.push_back(&values.back());
        bool same_qtype = true;
        bool all_exact = true;
        bool all_strings = true;
        for (const auto * branch : branches)
        {
            same_qtype &= branch->qtype.has_value() && branch->qtype == branches.front()->qtype;
            all_exact &= branch->qtype_is_exact;
            /// The branches may be lists of strings, like `$[c;("abc";"de");("f";"gh")]`: their items keep being strings.
            all_strings &= branch->is_string && branch->depth == branches.front()->depth;
        }
        bool all_numbers = std::all_of(branches.begin(), branches.end(),
            [](const QValue * branch) { return !branch->is_string && branch->qtype && isNumberType(*branch->qtype); });
        if (same_qtype)
        {
            result.qtype = branches.front()->qtype;
            result.qtype_is_exact = all_exact;
        }
        else if (all_numbers)
        {
            /// Numbers of different types are promoted by `multiIf` as by arithmetic: `$[c;x*0.5;x+y]` is a float.
            QType promoted = *branches.front()->qtype;
            for (const auto * branch : branches)
                promoted = promoteNumbers(promoted, *branch->qtype);
            result.qtype = promoted;
            result.qtype_is_exact = false;
        }
        if (all_strings)
            result.is_string = true;
        return result;
    }

    call.expectArgs(2);
    QValue target = call.scalarArg(0);
    QValue value = call.scalarArg(1);
    if (auto name = constantString(target); name && (target.qtype == QType::Symbol || target.qtype == QType::Char))
        return castValue(call, *name, value);
    if (auto n = constantInt(target); n && value.is_string)
    {
        /// `5$"abc"`: pad or truncate a string.
        QValue result = value;
        if (*n >= 0)
            result.ast = fn("rightPad", value.ast, lit(Field(*n)), lit(Field(String(" "))));
        else
            result.ast = fn("leftPad", value.ast, lit(Field(-*n)), lit(Field(String(" "))));
        return result;
    }
    call.unsupported("This form of '$'");
}

QValue movingWindow(Call & call, const String & function)
{
    call.expectArgs(2);
    auto n = constantInt(call.arg(0));
    if (!n || *n <= 0)
        call.fail(ErrorCodes::BAD_ARGUMENTS, "the window size must be a positive integer literal");
    UInt64 size = static_cast<UInt64>(*n);
    /// A null is less than any other item in q, so a moving minimum is a null when there is a null in its window. A moving
    /// maximum skips the nulls, like `max` does: `2 mmax 1 0N 0N` is `1 1 0N`, as `mmax` is `{(x-1)|':/y}` in q.
    bool null_is_minimum = function == "min";
    auto null_if_any = [](ASTPtr nulls, ASTPtr value) { return fn("if", fn("greater", nulls, lit(Field(static_cast<UInt64>(0)))), lit(Field()), value); };
    QValue moving = uniform(call,
        [&](ASTPtr column)
        {
            /// The moving sum takes a null for zero, as `sums` does: a window of nothing but nulls is zero, not a null.
            ASTPtr argument = function == "sum" ? fn("ifNull", column, lit(Field(static_cast<UInt64>(0)))) : column;
            ASTPtr result = call.compiler.makeWindowFunction(function, {argument}, call.scope, size - 1, 0);
            if (null_is_minimum)
                result = null_if_any(call.compiler.makeWindowFunction("sum", {fn("isNull", column)}, call.scope, size - 1, 0), result);
            return result;
        },
        [&](ASTPtr list)
        {
            /// The moving sum takes a null for zero, like the running one.
            if (function == "sum")
                list = nullsAsZeros(call.compiler, std::move(list));
            auto windows = [&](ASTPtr index)
            {
                /// The window ends at the item: `(start, index - start + 1)`. The length must be unsigned.
                ASTPtr start = fn("greatest", one(), fn("minus", index, lit(Field(size - 1))));
                return fn("tuple", start, fn("toUInt64", fn("plus", fn("minus", index, start), one())));
            };
            ASTPtr result = reduceInRanges(call.compiler, function, list, windows);
            if (null_is_minimum)
            {
                String item = call.compiler.newLambdaParameter();
                ASTPtr nulls = reduceInRanges(call.compiler, "sum", fn("arrayMap", makeLambda({item}, fn("isNull", ident(item))), list), windows);
                String minimum = call.compiler.newLambdaParameter();
                String count = call.compiler.newLambdaParameter();
                result = fn("arrayMap", makeLambda({minimum, count}, null_if_any(ident(count), ident(minimum))), result, nulls);
            }
            return result;
        });
    /// Only the moving extremes keep the type of the items: the sums of booleans are ints (`2 msum 11b` is `1 2i`),
    /// the averages and the deviations are floats, and the counts are longs.
    if (function == "sum")
        floatNansAsNulls(call.compiler, moving, call.arg(1));
    /// The averages and the deviations are NaN for a window of infinities or of nothing but nulls, whatever the type
    /// of the items: `2 mdev 0w 0w` is `0n 0n`.
    else if (function == "avg" || function == "stddevPop")
        nansAsNulls(call.compiler, moving, call.arg(1));
    if (function == "sum")
        moving.qtype = sumType(moving.qtype);
    else if (function == "avg" || function == "stddevPop")
    {
        moving.setDeterminedQType(QType::Float);
        moving.is_string = false;
    }
    else if (function == "count")
    {
        moving.setDeterminedQType(QType::Long);
        moving.is_string = false;
    }
    return moving;
}

QValue xbar(Call & call)
{
    call.expectArgs(2);
    QValue step = call.scalarArg(0);
    QValue value = call.scalarArg(1);
    bool temporal = value.qtype == QType::Timestamp || value.qtype == QType::Datetime || value.qtype == QType::Date || value.qtype == QType::Month;
    bool clock = value.qtype == QType::Minute || value.qtype == QType::Second || value.qtype == QType::Time || value.qtype == QType::Timespan;

    /// A month, a date, and a timestamp are rounded as the counts of their units since 2000.01.01, like in q:
    /// `7 xbar 2000.01m` is 2000.01m, the month zero. (`toStartOfInterval` counts the months from 1900 and the days and
    /// the nanoseconds from 1970, so its buckets are other ones when the width does not divide those offsets.)
    bool step_is_clock = step.qtype == QType::Timespan || step.qtype == QType::Minute || step.qtype == QType::Second || step.qtype == QType::Time;
    auto nanoseconds_in_unit = [](QType type) -> UInt64
    {
        switch (type)
        {
            case QType::Minute: return 60'000'000'000;
            case QType::Second: return 1'000'000'000;
            case QType::Time: return 1'000'000;
            default: return 1;
        }
    };
    /// A width that is a time is an exact integer count of nanoseconds (a floating count of seconds would lose one).
    std::optional<QType> step_type = step.qtype;
    auto clock_width_nanoseconds = [&](ASTPtr width)
    {
        return fn("multiply", temporalToNumber(std::move(width), *step_type, call), lit(Field(nanoseconds_in_unit(*step_type))));
    };
    bool counted = value.qtype == QType::Timestamp || ((value.qtype == QType::Month || value.qtype == QType::Date) && !step_is_clock);
    if (counted)
    {
        QType temporal_type = *value.qtype;
        return binary(call,
            [&](ASTPtr width, ASTPtr x)
            {
                /// A width that is a time is a number of nanoseconds for a timestamp.
                if (step_is_clock)
                    width = clock_width_nanoseconds(std::move(width));
                ASTPtr count = temporalToNumber(std::move(x), temporal_type, call);
                return numberToTemporal(fn("minus", count, fn("positiveModulo", count, std::move(width))), temporal_type, call);
            },
            temporal_type);
    }

    /// `xbar` is atomic: a list is rounded item by item.
    if (temporal)
    {
        QType temporal_type = *value.qtype;
        return binary(call,
            [&](ASTPtr width, ASTPtr x)
            {
                ASTPtr interval;
                if (step_is_clock)
                    interval = fn("toIntervalNanosecond", clock_width_nanoseconds(std::move(width)));
                else if (temporal_type == QType::Month)
                    interval = fn("toIntervalMonth", std::move(width));
                else if (temporal_type == QType::Date)
                    interval = fn("toIntervalDay", std::move(width));
                else
                    interval = fn("toIntervalNanosecond", std::move(width));
                return fn("toStartOfInterval", std::move(x), std::move(interval));
            },
            temporal_type);
    }

    if (clock)
    {
        /// Times of day are rounded as integer counts of nanoseconds: the value and a width that is a time are exact
        /// there, and a floating count of seconds would lose a nanosecond (`1 xbar 0D00:00:00.000000009` stays 9
        /// nanoseconds). A width that is a number counts the units of the value. The conversions keep a null.
        QType clock_type = *value.qtype;
        return binary(call,
            [&](ASTPtr width, ASTPtr x)
            {
                ASTPtr width_nanoseconds = step_is_clock
                    ? clock_width_nanoseconds(std::move(width))
                    : fn("toInt64", fn("multiply", std::move(width), lit(Field(nanoseconds_in_unit(clock_type)))));
                ASTPtr count = fn("multiply", temporalToNumber(std::move(x), clock_type, call), lit(Field(nanoseconds_in_unit(clock_type))));
                ASTPtr rounded = fn("minus", count, fn("positiveModulo", count->clone(), std::move(width_nanoseconds)));
                return numberToTemporal(fn("intDiv", std::move(rounded), lit(Field(nanoseconds_in_unit(clock_type)))), clock_type, call);
            },
            clock_type);
    }

    return binary(call, [](ASTPtr n, ASTPtr x) { return fn("minus", x, fn("positiveModulo", x, n)); });
}

QValue inValue(Call & call)
{
    call.expectArgs(2);
    QValue value = call.scalarArg(0);
    if (call.arg(1).kind == QValueKind::Table)
    {
        const QTable & table = *call.arg(1).table;
        if (table.columns.size() != 1)
            call.fail(ErrorCodes::TYPE_MISMATCH, "the table must have one column");
        QSelectBuilder builder = selectColumns(table);
        auto subquery = make_intrusive<ASTSubquery>(builder.build());
        QValue result = call.compiler.atomic(call.name, {value}, [&](const ASTs & asts) { return fn("in", asts[0], subquery); }, call.scope);
        result.setDeterminedQType(QType::Boolean);
        return result;
    }
    QValue list = call.scalarArg(1);
    if (list.kind == QValueKind::Column && list.depth == 0)
    {
        /// A column on the right is the whole list of its values, not the value of each row: `where x in y` selects
        /// the rows whose `x` is any of the values of `y`. The column is collected and given to every row.
        if (!call.scope)
            call.unsupported("'in' with a column on the right outside a q-sql template");
        QValue collected = QCompiler::scalar(call.compiler.collectColumn(call.compiler.columnForAggregation(list, call.scope)), 1);
        collected.aggregated = true;
        collected.qtype = list.qtype;
        collected.is_string = list.is_string;
        list = call.compiler.broadcast(collected, call.scope);
        if (value.kind == QValueKind::Scalar && value.aggregated)
            value = call.compiler.broadcast(value, call.scope);
        QValue result = call.compiler.atomic(call.name, {value}, [&](const ASTs & asts) { return fn("has", list.ast, asts[0]); }, call.scope);
        /// The result has a value for each row, also for an atom on the left: `1 in x`.
        result.kind = QValueKind::Column;
        result.aggregated = false;
        result.windowed = true;
        result.qtype = QType::Boolean;
        result.qtype_is_exact = true;
        result.is_string = false;
        return result;
    }
    if (list.depth == 0)
        /// A null is in a null, as it is in a list with a null.
        return comparison(call, "equals");
    if (list.kind == QValueKind::Column)
        call.unsupported("'in' with a column on the right");
    /// An aggregate list, like `(sum x;2*sum x)`, is given to every row of a column on the left, as for `bin`.
    list = captureList(call, std::move(list), value);
    QValue result = call.compiler.atomic(call.name, {value}, [&](const ASTs & asts) { return fn("has", list.ast, asts[0]); }, call.scope);
    keepCapturedList(result, list);
    result.qtype = QType::Boolean;
    result.qtype_is_exact = true;
    return result;
}

QValue sqlTable(Call & call)
{
    call.expectArgs(1);
    auto text = constantString(call.arg(0));
    if (!text)
        call.fail(ErrorCodes::BAD_ARGUMENTS, "expected a string with a ClickHouse query");
    const auto & settings = call.compiler.getContext()->getSettingsRef();
    ParserQuery parser(text->data() + text->size());
    ASTPtr query = parseQuery(parser, text->data(), text->data() + text->size(), "", settings[Setting::max_query_size],
        settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
    if (!query->as<ASTSelectWithUnionQuery>())
        call.fail(ErrorCodes::BAD_ARGUMENTS, "expected a SELECT query");

    /// The query parameters of the request (`{name:Type}`) are substituted here: the structure of the query is analyzed
    /// right away, and the analysis does not take the parameters. The substitution of the parameters in the compiled
    /// query, which is done for every query, comes too late for that.
    ReplaceQueryParameterVisitor visitor(call.compiler.getContext()->getQueryParameters());
    visitor.visit(query);

    return tableValue(call.compiler, query);
}

/// `where` of a boolean list: the indices of the true items.
/// `where` of a list of integers: the index of every item, as many times as the item says (`where 2 0 1` is `0 0 2`).
QValue h_where(Call & c)
{
    c.expectArgs(1);
    QValue value = c.scalarArg(0);
    if (value.kind == QValueKind::Column)
        c.unsupported("where of a column (use the where phrase)");
    if (value.depth != 1)
        c.fail(ErrorCodes::TYPE_MISMATCH, "expected a list of booleans or integers");
    String index = c.compiler.newLambdaParameter();
    String item = c.compiler.newLambdaParameter();
    QValue result = value;
    if (value.qtype == QType::Boolean)
    {
        String position = c.compiler.newLambdaParameter();
        ASTPtr selected = fn("arrayFilter", makeLambda({index, item}, ident(item)), fn("arrayEnumerate", value.ast), value.ast);
        result.ast = fn("arrayMap", makeLambda({position}, fn("minus", ident(position), one())), selected);
    }
    else if (!value.qtype || value.qtype == QType::Byte || value.qtype == QType::Short || value.qtype == QType::Int || value.qtype == QType::Long)
    {
        /// Also for a list of an unknown type, like one from a query in SQL: a boolean is one copy or none.
        /// A negative number of copies is an error, as in q.
        ASTPtr copies = fn("arrayWithConstant", fn("toUInt64", fn("assumeNotNull", ident(item))), fn("toInt64", fn("minus", ident(index), one())));
        result.ast = fn("arrayFlatten", fn("arrayMap", makeLambda({index, item}, copies), fn("arrayEnumerate", value.ast), value.ast));
    }
    else
        c.fail(ErrorCodes::TYPE_MISMATCH, "expected a list of booleans or integers");
    result.setDeterminedQType(QType::Long);
    return result;
}

bool isClockType(std::optional<QType> type)
{
    return type == QType::Timespan || type == QType::Time || type == QType::Second || type == QType::Minute;
}

bool isDateTimeType(std::optional<QType> type)
{
    return type == QType::Timestamp || type == QType::Datetime;
}

/// The count of seconds of a temporal value as a decimal with nine digits after the point. It is exact for every
/// temporal type, while a `Float64` cannot tell two adjacent nanoseconds of a present-day timestamp apart.
ASTPtr exactSeconds(ASTPtr value, std::optional<QType> type)
{
    auto scale = [] { return lit(Field(static_cast<UInt64>(9))); };
    /// `DateTime` or `DateTime64` of any scale.
    if (isDateTimeType(type))
        return fn("toDecimal128", fn("toDateTime64", std::move(value), scale()), scale());
    /// `Time` is a count of whole seconds.
    if (type == QType::Minute || type == QType::Second)
        return fn("toDecimal128", fn("toInt64", std::move(value)), scale());
    /// `Time64` of any scale.
    return fn("toDecimal128", std::move(value), scale());
}

/// Arithmetic of times of day and durations, which ClickHouse does not have for `Time` and `Time64`:
/// `10:30:00.000 + 00:00:01.500`, and the difference of two timestamps, which is a timespan.
std::optional<QValue> clockArithmetic(Call & call, const String & function)
{
    if (call.args.size() != 2)
        return std::nullopt;
    std::optional<QType> left = call.args[0].qtype;
    std::optional<QType> right = call.args[1].qtype;
    /// A temporal value and a number: the number counts the units of the temporal type, as in a cast. `2024.01m+1` is
    /// the next month and a timestamp plus one is the next nanosecond, while `plus` of ClickHouse would add a day to
    /// the date that a month is, and a second to the timestamp. The result has the temporal type.
    bool left_is_temporal = left && isTemporalType(*left);
    bool right_is_temporal = right && isTemporalType(*right);
    bool left_is_number = left && isNumberType(*left) && !call.args[0].is_string;
    bool right_is_number = right && isNumberType(*right) && !call.args[1].is_string;
    if ((left_is_temporal && right_is_number) || (function == "plus" && left_is_number && right_is_temporal))
    {
        bool temporal_first = left_is_temporal;
        QType temporal_type = temporal_first ? *left : *right;
        return binary(call,
            [&](ASTPtr a, ASTPtr b)
            {
                ASTPtr count = temporalToNumber(temporal_first ? a : b, temporal_type, call);
                ASTPtr number = temporal_first ? b : a;
                ASTPtr sum = temporal_first ? fn(function, std::move(count), std::move(number)) : fn(function, std::move(number), std::move(count));
                return numberToTemporal(std::move(sum), temporal_type, call);
            },
            temporal_type);
    }

    /// The difference of two months is a number of months, and of two dates a number of days.
    /// (`minus` of ClickHouse does not take two dates, and a month is a date there.)
    if (function == "minus" && left && left == right && (*left == QType::Month || *left == QType::Date))
    {
        QType temporal_type = *left;
        return binary(call,
            [&](ASTPtr a, ASTPtr b)
            {
                return fn("minus", temporalToNumber(std::move(a), temporal_type, call), temporalToNumber(std::move(b), temporal_type, call));
            },
            QType::Int);
    }

    /// The difference of two datetimes is a float: a datetime of q counts days, `z-z` is `f`.
    if (function == "minus" && left == QType::Datetime && right == QType::Datetime)
    {
        return binary(call,
            [&](ASTPtr a, ASTPtr b)
            {
                ASTPtr seconds = fn("minus", exactSeconds(std::move(a), left), exactSeconds(std::move(b), right));
                return fn("divide", fn("toFloat64", std::move(seconds)), lit(Field(86400.0)));
            },
            QType::Float);
    }

    std::optional<QType> result_type;
    if (isClockType(left) && isClockType(right))
    {
        /// The more precise of the two types, whatever the order of the operands is: a minute and a second make a second.
        auto precision = [](QType type)
        {
            switch (type)
            {
                case QType::Timespan: return 3;
                case QType::Time: return 2;
                case QType::Second: return 1;
                default: return 0;
            }
        };
        result_type = precision(*left) >= precision(*right) ? *left : *right;
    }
    else if (function == "minus" && isDateTimeType(left) && isDateTimeType(right))
        result_type = QType::Timespan;
    else
        return std::nullopt;
    String type = qTypeToClickHouseType(*result_type);
    /// The result in `Time` is a count of whole seconds; in `Time64` it is converted from the decimal as it is.
    bool whole_seconds = result_type == QType::Minute || result_type == QType::Second;
    QValue result = binary(call,
        [&](ASTPtr a, ASTPtr b)
        {
            ASTPtr seconds = fn(function, exactSeconds(std::move(a), left), exactSeconds(std::move(b), right));
            if (whole_seconds)
                seconds = fn("toInt64", std::move(seconds));
            return castKeepingNulls(std::move(seconds), type);
        },
        result_type);
    return result;
}

/// `aj[keys; t1; t2]` and `aj0[keys; t1; t2]`: for each row of `t1`, the last row of `t2` with the same keys
/// that is not after it by the last key.
QValue asOfJoin(Call & call, bool key_from_right)
{
    call.expectArgs(3);
    auto keys = constantSymbols(call.arg(0));
    if (!keys)
        call.fail(ErrorCodes::TYPE_MISMATCH, "the first argument must be the symbols of the key columns");
    return joinTables(call, QJoinKind::AsOf, call.tableArg(1), call.tableArg(2), Names(keys->begin(), keys->end()), key_from_right);
}

const std::unordered_map<String, Handler> & handlers()
{
    static const std::unordered_map<String, Handler> map = []
    {
        std::unordered_map<String, Handler> h;

        /// Arithmetic and comparison.
        h["+"] = [](Call & c)
        {
            if (c.args.size() == 1)
                c.unsupported("flip");
            if (auto result = clockArithmetic(c, "plus"))
                return *result;
            return arithmetic(c, "plus");
        };
        h["-"] = [](Call & c)
        {
            if (c.args.size() == 1)
                /// The same as `neg`: `-1b` is `-1i`.
                return handlers().at("neg")(c);
            if (auto result = clockArithmetic(c, "minus"))
                return *result;
            return arithmetic(c, "minus");
        };
        h["*"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return firstOrLast(c, true);
            return arithmetic(c, "multiply");
        };
        h["%"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return handlers().at("reciprocal")(c);
            return binary(c, [](ASTPtr x, ASTPtr y) { return ratio(std::move(x), std::move(y)); }, QType::Float);
        };
        h["&"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return h_where(c);
            if (c.arg(0).qtype == QType::Boolean && c.arg(1).qtype == QType::Boolean)
                return binaryFunction(c, "and", QType::Boolean);

            /// A null is less than every other value in q, so the lesser of a null and a value is the null, while
            /// `least` of ClickHouse skips the nulls. (The greater of them is the value in both.)
            if (c.compiler.isNotNull(c.arg(0).ast) && c.compiler.isNotNull(c.arg(1).ast))
                return binaryFunction(c, "least");
            return binary(c,
                [](ASTPtr x, ASTPtr y)
                {
                    return fn("if", fn("or", fn("isNull", x), fn("isNull", y)), lit(Field()), fn("least", x, y));
                });
        };
        h["|"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return listFunction(c, [](ASTPtr list) { return fn("arrayReverse", list); });
            if (c.arg(0).qtype == QType::Boolean && c.arg(1).qtype == QType::Boolean)
                return binaryFunction(c, "or", QType::Boolean);
            /// A null is less than every other value in q, so the greater of a null and a value is the value. `greatest`
            /// gives a null for it under the setting `least_greatest_legacy_null_behavior`, so the null is replaced.
            if (c.compiler.isNotNull(c.arg(0).ast) && c.compiler.isNotNull(c.arg(1).ast))
                return binaryFunction(c, "greatest");
            return binary(c, [](ASTPtr x, ASTPtr y) { return fn("coalesce", ASTs{fn("greatest", x, y), x->clone(), y->clone()}); });
        };
        h["="] = [](Call & c) { return comparison(c, "equals"); };
        h["<>"] = [](Call & c) { return comparison(c, "notEquals"); };
        h["<"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return handlers().at("iasc")(c);
            return comparison(c, "less");
        };
        h[">"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return handlers().at("idesc")(c);
            return comparison(c, "greater");
        };
        h["<="] = [](Call & c) { return comparison(c, "lessOrEquals"); };
        h[">="] = [](Call & c) { return comparison(c, "greaterOrEquals"); };
        h["~"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return negation(c);
            c.expectArgs(2);
            QValue a = c.scalarArg(0);
            QValue b = c.scalarArg(1);

            /// Match is strict about the types, unlike `=`: `1~1h` is false. So when the q types of both values are known
            /// exactly and differ, or the values are lists of different depths, they do not match, whatever the values
            /// are. A column matches as the list of its values, and by the values alone: its q type is not exact
            /// (see `QValue::qtype_is_exact`).
            size_t depth_of_a = a.depth + (a.kind == QValueKind::Column ? 1 : 0);
            size_t depth_of_b = b.depth + (b.kind == QValueKind::Column ? 1 : 0);
            bool types_differ = a.qtype && b.qtype && a.qtype_is_exact && b.qtype_is_exact && *a.qtype != *b.qtype;
            if (types_differ || depth_of_a != depth_of_b)
            {
                QValue result = QCompiler::scalar(lit(Field(static_cast<UInt64>(0))));
                result.setDeterminedQType(QType::Boolean);
                return result;
            }

            if (a.kind == QValueKind::Column || b.kind == QValueKind::Column)
            {
                ASTPtr left = a.kind == QValueKind::Column ? c.compiler.collectColumn(c.compiler.columnForAggregation(a, c.scope)) : a.ast;
                ASTPtr right = b.kind == QValueKind::Column ? c.compiler.collectColumn(c.compiler.columnForAggregation(b, c.scope)) : b.ast;
                QValue result = QCompiler::scalar(fn("isNotDistinctFrom", left, right));
                result.aggregated = true;
                result.setDeterminedQType(QType::Boolean);
                return result;
            }
            QValue result = QCompiler::scalar(fn("isNotDistinctFrom", a.ast, b.ast));
            result.aggregated = a.aggregated || b.aggregated;
            result.setDeterminedQType(QType::Boolean);
            return result;
        };
        h["^"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return handlers().at("null")(c);
            if (isSymbol(c.arg(1)))
                return binary(c, [](ASTPtr fill, ASTPtr x) { return fn("if", isQNull(x, true), fill, x); });
            return binary(c, [](ASTPtr fill, ASTPtr x) { return fn("ifNull", x, fill); });
        };
        h[","] = [](Call & c)
        {
            if (c.args.size() == 1)
                return handlers().at("enlist")(c);
            return joinValues(c);
        };
        h["#"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return countValue(c);
            return takeValue(c);
        };
        h["_"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return unary(c, "floor", QType::Long);
            return dropValue(c);
        };
        h["!"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return handlers().at("til")(c);
            return bangValue(c);
        };
        h["$"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return handlers().at("string")(c);
            return castOrCond(c);
        };
        h["?"] = [](Call & c)
        {
            if (c.args.size() == 1)
                return handlers().at("distinct")(c);
            if (c.args.size() == 3)
            {
                /// The vector conditional `?[c;a;b]`.
                QValue a = c.scalarArg(1);
                QValue b = c.scalarArg(2);
                QValue result = c.compiler.atomic(c.name, {c.scalarArg(0), a, b},
                    [](const ASTs & asts) { return fn("if", asts[0], asts[1], asts[2]); }, c.scope);
                /// The result has the q type of the alternatives when they have the same one, exactly when both have it
                /// exactly: `?[1b;1h;2h]` is a short. A column has no exact q type (see `QValue::qtype_is_exact`).
                if (a.qtype && a.qtype == b.qtype)
                {
                    result.qtype = a.qtype;
                    result.qtype_is_exact = a.qtype_is_exact && b.qtype_is_exact && result.kind != QValueKind::Column;
                }
                /// A string alternative stays a string: `count ?[1b;"abc";"def"]` is 3.
                result.is_string = a.is_string && b.is_string;
                return result;
            }
            c.expectArgs(2);
            QValue list = c.scalarArg(0);
            QValue item = c.scalarArg(1);
            if (list.depth == 0 || list.kind == QValueKind::Column)
                c.unsupported("This form of '?' (random numbers or find in a column)");
            /// The list is captured in the search, not passed to `atomic`: an aggregated list is broadcast for an item
            /// that is a column, and it makes the result aggregated otherwise, like `(sum x;2*sum x)?3`.
            if (item.kind == QValueKind::Column && list.aggregated)
                list = c.compiler.broadcast(list, c.scope);
            QValue result = c.compiler.atomic(c.name, {item},
                [&](const ASTs & asts)
                {
                    ASTPtr position = fn("indexOf", list.ast, asts[0]);
                    return fn("if", fn("equals", position, lit(Field(static_cast<UInt64>(0)))), fn("length", list.ast), fn("minus", position, one()));
                },
                c.scope);
            if (result.kind == QValueKind::Column)
                result.windowed |= list.windowed;
            else
                result.aggregated |= list.aggregated;
            result.setDeterminedQType(QType::Long);
            return result;
        };
        h["@"] = [](Call & c)
        {
            if (c.args.size() == 1)
                c.unsupported("type");
            c.expectArgs(2);
            return c.compiler.applyValue(c.arg(0), {c.arg(1)}, c.env, c.scope, c.offset);
        };
        h["."] = [](Call & c)
        {
            c.expectArgs(2);
            QValue list = c.scalarArg(1);
            const auto * array = list.ast->as<ASTFunction>();
            if (!array || array->name != "array" || list.depth == 0)
                c.unsupported("Applying a function to a list that is not a literal");
            QValues items;
            for (const auto & item : array->arguments->children)
            {
                QValue value = list;
                value.ast = item;
                value.depth -= 1;
                items.push_back(std::move(value));
            }
            return c.compiler.applyValue(c.arg(0), std::move(items), c.env, c.scope, c.offset);
        };
        h[":"] = [](Call & c)
        {
            c.expectArgs(1);
            return c.arg(0);
        };
        h["::"] = [](Call & c)
        {
            c.expectArgs(1);
            return c.arg(0);
        };

        /// Monadic forms with a colon: `-:x`, `#:x`, ...
        static constexpr std::string_view glyphs = "+-*%&|<>=~,^#_!$?@.";
        for (char glyph : glyphs)
        {
            String name = String(1, glyph) + ":";
            String base(1, glyph);
            h[name] = [base](Call & c)
            {
                c.expectArgs(1);
                return handlers().at(base)(c);
            };
        }

        h["neg"] = [](Call & c)
        {
            /// The negation of a boolean, a byte, or a short is an int, as their arithmetic: `neg 1b` is `-1i`.
            QValue result = unary(c, "negate", std::nullopt, true);
            result.qtype = sumType(result.qtype);
            return result;
        };
        h["not"] = [](Call & c) { return negation(c); };
        h["abs"] = [](Call & c) { return unary(c, "abs", std::nullopt, true); };
        h["sqrt"] = [](Call & c) { return floatUnary(c, "sqrt"); };
        h["exp"] = [](Call & c) { return unary(c, "exp", QType::Float); };
        h["log"] = [](Call & c) { return floatUnary(c, "log"); };
        h["sin"] = [](Call & c) { return floatUnary(c, "sin"); };
        h["cos"] = [](Call & c) { return floatUnary(c, "cos"); };
        h["tan"] = [](Call & c) { return floatUnary(c, "tan"); };
        h["asin"] = [](Call & c) { return floatUnary(c, "asin"); };
        h["acos"] = [](Call & c) { return floatUnary(c, "acos"); };
        h["atan"] = [](Call & c) { return unary(c, "atan", QType::Float); };
        h["floor"] = [](Call & c) { return unary(c, "floor", QType::Long); };
        h["ceiling"] = [](Call & c) { return unary(c, "ceil", QType::Long); };
        h["signum"] = [](Call & c) { return unary(c, "sign", QType::Int); };
        h["reciprocal"] = [](Call & c)
        {
            c.expectArgs(1);
            QValue result = c.compiler.atomic(c.name, {c.scalarArg(0)}, [](const ASTs & asts) { return fn("divide", lit(Field(1.0)), asts[0]); }, c.scope);
            result.setDeterminedQType(QType::Float);
            return result;
        };
        h["null"] = [](Call & c)
        {
            c.expectArgs(1);
            bool symbol = isSymbol(c.arg(0));
            QValue result = c.compiler.atomic(c.name, {c.scalarArg(0)}, [&](const ASTs & asts) { return isQNull(asts[0], symbol); }, c.scope);
            result.qtype = QType::Boolean;
            result.qtype_is_exact = true;
            result.is_string = false;
            return result;
        };
        h["upper"] = [](Call & c) { return unary(c, "upper", std::nullopt, true, true); };
        h["lower"] = [](Call & c) { return unary(c, "lower", std::nullopt, true, true); };
        h["trim"] = [](Call & c) { return unary(c, "trimBoth", std::nullopt, true, true); };
        h["ltrim"] = [](Call & c) { return unary(c, "trimLeft", std::nullopt, true, true); };
        h["rtrim"] = [](Call & c) { return unary(c, "trimRight", std::nullopt, true, true); };
        h["string"] = [](Call & c) { return unary(c, "toString", QType::Char, false, true); };

        /// `and` and `or` are the lesser and the greater of two values, like `&` and `|`: `2 and 3` is 2.
        h["and"] = [](Call & c)
        {
            c.expectArgs(2);
            return handlers().at("&")(c);
        };
        h["or"] = [](Call & c)
        {
            c.expectArgs(2);
            return handlers().at("|")(c);
        };
        h["mod"] = [](Call & c) { return binaryFunction(c, "positiveModulo"); };
        h["div"] = [](Call & c)
        {
            /// The quotient rounded down. `intDiv` is exact for the integers and rounds to zero, so one is subtracted
            /// when there is a remainder and the signs differ. (`floor(x / y)` goes through `Float64`, which does not
            /// hold the integers above 2^53.)
            return binary(c,
                [](ASTPtr x, ASTPtr y)
                {
                    ASTPtr zero = lit(Field(static_cast<UInt64>(0)));
                    ASTPtr rounded_up = fn("and", fn("notEquals", fn("modulo", x, y), zero), fn("notEquals", fn("less", x, zero), fn("less", y, zero)));
                    return fn("minus", fn("intDiv", x, y), rounded_up);
                },
                QType::Long);
        };
        /// A negative base to a fractional power is the q null: `-1 xexp 0.5` is `0n`.
        h["xexp"] = [](Call & c) { return binary(c, [](ASTPtr x, ASTPtr y) { return nanAsNull(fn("pow", std::move(x), std::move(y))); }, QType::Float); };
        h["xlog"] = [](Call & c)
        {
            return binary(c, [](ASTPtr base, ASTPtr x) { return nanAsNull(fn("divide", fn("log", x), fn("log", base))); }, QType::Float);
        };
        h["xbar"] = [](Call & c) { return xbar(c); };
        h["in"] = [](Call & c) { return inValue(c); };
        h["within"] = [](Call & c)
        {
            c.expectArgs(2);
            QValue value = c.scalarArg(0);
            QValue range = c.scalarArg(1);
            if (range.depth != 1 || range.kind != QValueKind::Scalar)
                c.fail(ErrorCodes::TYPE_MISMATCH, "the right argument must be a pair (low; high)");
            range = captureList(c, std::move(range), value);
            /// The bounds are compared by the rules of q: a null is in the range that starts with a null.
            bool plain = c.compiler.isNotNull(value.ast) && c.compiler.isNotNull(range.ast);
            QValue result = c.compiler.atomic(c.name, {value},
                [&](const ASTs & asts)
                {
                    return fn("and", compare("greaterOrEquals", asts[0], fn("arrayElement", range.ast, one()), plain),
                        compare("lessOrEquals", asts[0], fn("arrayElement", range.ast, lit(Field(static_cast<UInt64>(2)))), plain));
                },
                c.scope);
            keepCapturedList(result, range);
            result.setDeterminedQType(QType::Boolean);
            return result;
        };
        h["like"] = [](Call & c)
        {
            c.expectArgs(2);
            auto pattern = constantString(c.arg(1));
            if (!pattern)
                c.unsupported("A pattern that is not a string literal");
            String regexp = likePatternToRegexp(*pattern);
            QValue result = c.compiler.atomic(c.name, {c.scalarArg(0)},
                [&](const ASTs & asts) { return fn("match", asts[0], lit(Field(regexp))); }, c.scope);
            result.setDeterminedQType(QType::Boolean);
            result.is_string = false;
            return result;
        };
        h["ssr"] = [](Call & c)
        {
            c.expectArgs(3);
            QValue result = c.compiler.atomic(c.name, {c.scalarArg(0), c.scalarArg(1), c.scalarArg(2)},
                [](const ASTs & asts) { return fn("replaceAll", asts[0], asts[1], asts[2]); }, c.scope);
            /// `ssr` gives strings: `(ssr["abc";"b";"x"])~`axc` is false.
            result.setDeterminedQType(QType::Char);
            result.is_string = true;
            return result;
        };
        h["sv"] = [](Call & c)
        {
            c.expectArgs(2);
            QValue separator = c.scalarArg(0);
            QValue list = c.scalarArg(1);
            if (list.depth == 0 || !separator.is_string)
                c.unsupported("This form of 'sv'");
            QValue result = QCompiler::scalar(fn("arrayStringConcat", list.ast, separator.ast), list.depth - 1);
            result.is_string = true;
            result.kind = list.kind;
            result.aggregated = list.aggregated || separator.aggregated;
            result.windowed = list.windowed || separator.windowed;
            /// `sv` gives a string, or a symbol for a symbol separator, as `` `.` sv `a`b `` is `` `a.b ``.
            result.setDeterminedQType(isSymbol(separator) ? QType::Symbol : QType::Char);
            return result;
        };
        h["vs"] = [](Call & c)
        {
            c.expectArgs(2);
            QValue separator = c.scalarArg(0);
            QValue value = c.scalarArg(1);
            if (!separator.is_string)
                c.unsupported("This form of 'vs'");
            QValue result = c.compiler.atomic(c.name, {value}, [&](const ASTs & asts) { return fn("splitByString", separator.ast, asts[0]); }, c.scope);
            result.depth += 1;
            result.is_string = true;
            /// `vs` gives a list of strings, or of symbols for a symbol separator.
            result.setDeterminedQType(isSymbol(separator) ? QType::Symbol : QType::Char);
            return result;
        };
        h["bin"] = [](Call & c)
        {
            c.expectArgs(2);
            QValue list = c.scalarArg(0);
            if (list.depth != 1 || list.kind != QValueKind::Scalar)
                c.fail(ErrorCodes::TYPE_MISMATCH, "the left argument must be a sorted list");
            QValue value = c.scalarArg(1);
            list = captureList(c, std::move(list), value);
            QValue result = c.compiler.atomic(c.name, {value},
                [&](const ASTs & asts)
                {
                    /// The items are compared by the rules of q: a null is less than every other value, so the nulls at the
                    /// start of the list are counted too.
                    String item = c.compiler.newLambdaParameter();
                    return fn("minus", fn("arrayCount", makeLambda({item}, compare("lessOrEquals", ident(item), asts[0], false)), list.ast), one());
                },
                c.scope);
            keepCapturedList(result, list);
            result.setDeterminedQType(QType::Long);
            return result;
        };
        h["except"] = [](Call & c)
        {
            c.expectArgs(2);
            QValue left = c.scalarArg(0);
            QValue right = c.scalarArg(1);
            if (left.kind == QValueKind::Column)
                left = columnToList(c, left);
            if (right.kind == QValueKind::Column)
                right = columnToList(c, right);
            if (right.depth == 0)
                right = QCompiler::scalar(fn("array", right.ast), 1);
            String item = c.compiler.newLambdaParameter();
            QValue result = left;
            result.ast = fn("arrayFilter", makeLambda({item}, fn("not", fn("has", right.ast, ident(item)))), left.ast);
            result.aggregated |= right.aggregated;
            return result;
        };
        h["inter"] = [](Call & c)
        {
            c.expectArgs(2);
            QValue left = c.scalarArg(0);
            QValue right = c.scalarArg(1);
            if (left.kind == QValueKind::Column)
                left = columnToList(c, left);
            if (right.kind == QValueKind::Column)
                right = columnToList(c, right);
            String item = c.compiler.newLambdaParameter();
            QValue result = left;
            result.ast = fn("arrayFilter", makeLambda({item}, fn("has", right.ast, ident(item))), left.ast);
            result.aggregated |= right.aggregated;
            return result;
        };
        h["union"] = [](Call & c)
        {
            c.expectArgs(2);
            QValue result = joinValues(c);
            if (result.kind == QValueKind::Table)
            {
                /// The distinct rows of the two tables, in the order of their first occurrence.
                QSelectBuilder builder = selectColumns(*result.table);
                builder.distinct = true;
                return tableValue(c.compiler, builder.build(), result.table->keys);
            }
            result.ast = distinctKeepingNulls(c.compiler, result.ast);
            return result;
        };

        /// Aggregates.
        /// The sum of nothing but nulls is zero, as of an empty list: `sum 0N 0N` is 0. The sum of an atom is the atom.
        h["sum"] = [](Call & c)
        {
            c.expectArgs(1);
            if (auto empty = reduceUntypedEmptyList(c, Field(static_cast<Int64>(0)), QType::Long))
                return *empty;
            if (auto itemwise = aggregateItemwise(c, "sum"))
                return *itemwise;
            const QValue & arg = c.arg(0);
            bool numeric = !arg.is_string && arg.depth <= 1 && (!arg.qtype || isNumberType(*arg.qtype));
            /// The sum of infinities of both signs is a NaN, which is the q null: `null sum 0w -0w` is 1.
            bool floating = numeric && (arg.qtype == QType::Float || arg.qtype == QType::Real);
            auto zero_for_nulls = [numeric, floating](ASTPtr sum)
            {
                ASTPtr result = numeric ? fn("ifNull", std::move(sum), lit(Field(static_cast<UInt64>(0)))) : sum;
                return floating ? nanAsNull(std::move(result)) : result;
            };
            QValue result = aggregate(c,
                [&](ASTPtr column) { return zero_for_nulls(fn("sum", std::move(column))); },
                [&](ASTPtr list) { return zero_for_nulls(fn("arrayReduce", lit(Field(String("sum"))), std::move(list))); });
            if (result.ast != arg.ast)
                result.qtype = sumType(result.qtype);
            return result;
        };
        h["avg"] = [](Call & c)
        {
            if (auto empty = reduceUntypedEmptyList(c, Field(), QType::Float))
                return *empty;
            if (auto itemwise = aggregateItemwise(c, "avg"))
                return *itemwise;
            return aggregate(c,
                [](ASTPtr column) { return nanAsNull(fn("avg", std::move(column))); },
                [](ASTPtr list) { return nanAsNull(fn("arrayReduce", lit(Field(String("avg"))), std::move(list))); },
                false, QType::Float);
        };
        h["min"] = [](Call & c)
        {
            if (auto itemwise = aggregateItemwise(c, "min"))
                return *itemwise;
            return extremum(c, true);
        };
        h["max"] = [](Call & c)
        {
            if (auto itemwise = aggregateItemwise(c, "max"))
                return *itemwise;
            return extremum(c, false);
        };
        h["med"] = [](Call & c)
        {
            /// The median of q is the mean of the two middle values when the count of the values is even. The nulls are
            /// a part of the population, ordered before the other values: `med 1 2 0N 4` is 1.5, the mean of 1 and 2.
            /// The quantile functions of ClickHouse skip the nulls, so the values are sorted with the nulls first, and the
            /// middle ones are averaged, skipping a null among them.
            auto median_of_sorted = [](ASTPtr sorted)
            {
                ASTPtr count = fn("toInt64", fn("length", sorted->clone()));
                ASTPtr middle = fn("arraySlice", sorted,
                    fn("intDiv", fn("plus", count, one()), lit(Field(static_cast<Int64>(2)))),
                    fn("minus", lit(Field(static_cast<Int64>(2))), fn("modulo", count->clone(), lit(Field(static_cast<Int64>(2))))));
                return nanAsNull(fn("arrayReduce", lit(Field(String("avg"))), std::move(middle)));
            };
            return aggregate(c,
                [&](ASTPtr column) -> ASTPtr
                {
                    ASTPtr nulls = fn("arrayWithConstant", fn("countIf", fn("isNull", column->clone())), lit(Field()));
                    return median_of_sorted(fn("arrayConcat", std::move(nulls), fn("arraySort", fn("groupArray", std::move(column)))));
                },
                [&](ASTPtr list) -> ASTPtr
                {
                    String item = c.compiler.newLambdaParameter();
                    String other = c.compiler.newLambdaParameter();
                    ASTPtr nulls = fn("arrayFilter", makeLambda({item}, fn("isNull", ident(item))), list->clone());
                    ASTPtr values = fn("arraySort", fn("arrayFilter", makeLambda({other}, fn("isNotNull", ident(other))), std::move(list)));
                    return median_of_sorted(fn("arrayConcat", std::move(nulls), std::move(values)));
                },
                false, QType::Float);
        };
        h["dev"] = [](Call & c) { return floatAggregate(c, "stddevPop", /* fold_atom = */ true); };
        h["sdev"] = [](Call & c) { return floatAggregate(c, "stddevSamp", /* fold_atom = */ true); };
        h["var"] = [](Call & c) { return floatAggregate(c, "varPop", /* fold_atom = */ true); };
        h["svar"] = [](Call & c) { return floatAggregate(c, "varSamp", /* fold_atom = */ true); };
        h["prd"] = [](Call & c)
        {
            c.expectArgs(1);
            if (auto empty = reduceUntypedEmptyList(c, Field(static_cast<Int64>(1)), QType::Long))
                return *empty;
            if (auto itemwise = aggregateItemwise(c, "prd"))
                return *itemwise;
            /// The product of integers is an integer: `arrayProduct` gives a float, which loses the precision above 2^53.
            bool integer = hasIntegerItems(c.arg(0));
            /// The product of an infinity and zero is a NaN, which is the q null: `null prd 0w 0` is 1.
            bool floating = !c.arg(0).is_string && (c.arg(0).qtype == QType::Float || c.arg(0).qtype == QType::Real);
            auto product = [&c, integer, floating](ASTPtr list)
            {
                if (!integer)
                    return floating ? nanAsNull(fn("arrayProduct", std::move(list))) : fn("arrayProduct", std::move(list));
                String accumulator = c.compiler.newLambdaParameter();
                String item = c.compiler.newLambdaParameter();
                return fn("arrayFold", makeLambda({accumulator, item}, fn("multiply", ident(accumulator), fn("toInt64", ident(item)))),
                    std::move(list), fn("toInt64", one()));
            };
            QValue result = aggregate(c, [&](ASTPtr column) { return product(fn("groupArray", column)); },
                [&](ASTPtr list) { return product(withoutNulls(c.compiler, std::move(list))); });
            if (integer && result.ast != c.arg(0).ast)
                result.qtype = sumType(result.qtype);
            return result;
        };
        /// `all` and `any` test whether the values are not zero, whatever their type is: 256 and 0.5 are true.
        /// A null is not zero. They return a boolean for an atom as well.
        auto all_or_any = [](bool all)
        {
            return [all](Call & c)
            {
                auto truth = [](ASTPtr value) { return fn("ifNull", fn("notEquals", std::move(value), lit(Field(static_cast<UInt64>(0)))), one()); };

                c.expectArgs(1);
                QValue value = c.scalarArg(0);
                if (value.kind != QValueKind::Column && value.depth == 0)
                {
                    /// The characters of a string are not zero, so only `any` of an empty string is false.
                    ASTPtr test = !value.is_string ? truth(value.ast) : (all ? one() : fn("notEmpty", value.ast));
                    QValue result = QCompiler::scalar(fn("toBool", test));
                    result.aggregated = value.aggregated;
                    result.setDeterminedQType(QType::Boolean);
                    return result;
                }
                return aggregate(c,
                    [&](ASTPtr column)
                    {
                        /// `max` of no rows is zero: `any` of nothing is false, and `all` of nothing is true, as in q.
                        if (all)
                            return fn("toBool", fn("not", fn("max", fn("not", truth(std::move(column))))));
                        return fn("toBool", fn("max", truth(std::move(column))));
                    },
                    [&](ASTPtr list)
                    {
                        String item = c.compiler.newLambdaParameter();
                        return fn("toBool", fn(all ? "arrayAll" : "arrayExists", makeLambda({item}, truth(ident(item))), std::move(list)));
                    }, false, QType::Boolean);
            };
        };
        h["all"] = all_or_any(true);
        h["any"] = all_or_any(false);
        h["count"] = [](Call & c) { return countValue(c); };
        h["first"] = [](Call & c) { return firstOrLast(c, true); };
        h["last"] = [](Call & c) { return firstOrLast(c, false); };
        h["wavg"] = [](Call & c)
        {
            c.expectArgs(2);
            QValue weights = c.scalarArg(0);
            QValue values = c.scalarArg(1);
            /// A null in either argument excludes the whole pair. The product of such a pair is a null, and the sum skips it.
            /// The sum of the weights has to skip the same pairs, so a weight is replaced with a null where the value is one.
            /// The result is a float, and so are the products and the sums: the products of integers can overflow.
            /// A product that is a NaN is the q null, as of `*`, so the sum skips it: `0w 1f wavg 0 2f` is 0.
            QValue product = c.compiler.atomic(c.name, {weights, values},
                [](const ASTs & asts) { return nanAsNull(fn("multiply", fn("toFloat64", asts[0]), fn("toFloat64", asts[1]))); }, c.scope);
            QValue paired_weights = c.compiler.atomic(c.name, {weights, values},
                [](const ASTs & asts) { return fn("if", fn("isNull", asts[1]), lit(Field()), fn("toFloat64", asts[0])); }, c.scope);
            QValues numerator_args{product};
            Call numerator_call{c.compiler, c.name, numerator_args, c.env, c.scope, c.offset};
            QValue numerator = simpleAggregate(numerator_call, "sum");
            /// The sum of nothing but null products is zero, as for `sum` and `wsum`: `0w 0w wavg 0 0f` is 0, as
            /// `(sum (0w 0w)*0 0f)%sum 0w 0w`. The product of two atoms is not summed, and stays a null.
            if (numerator.ast != product.ast && numerator.depth == 0)
                numerator.ast = fn("ifNull", numerator.ast, lit(Field(0.0)));
            QValues denominator_args{paired_weights};
            Call denominator_call{c.compiler, c.name, denominator_args, c.env, c.scope, c.offset};
            QValue denominator = simpleAggregate(denominator_call, "sum");
            QValue result = QCompiler::scalar(ratio(numerator.ast, denominator.ast), numerator.depth);
            result.aggregated = numerator.aggregated || denominator.aggregated;
            result.setDeterminedQType(QType::Float);
            return result;
        };
        h["wsum"] = [](Call & c)
        {
            c.expectArgs(2);
            /// A floating point sum, as `wavg`: the products of integers would overflow. A product that is a NaN is the q
            /// null, as of `*`, so the sum skips it: `0w 1f wsum 0 2f` is 2, as `sum (0w 1f)*0 2f`.
            QValue product = c.compiler.atomic(c.name, {c.scalarArg(0), c.scalarArg(1)},
                [](const ASTs & asts) { return nanAsNull(fn("multiply", fn("toFloat64", asts[0]), fn("toFloat64", asts[1]))); }, c.scope);
            product.setDeterminedQType(QType::Float);
            QValues sum_args{product};
            Call sum_call{c.compiler, c.name, sum_args, c.env, c.scope, c.offset};
            QValue result = simpleAggregate(sum_call, "sum");
            /// The sum of nothing but nulls is zero, as for `sum`: `0N 0N wsum 1 2` is 0. The product of two atoms is
            /// not summed, and stays a null.
            if (result.ast != product.ast && result.depth == 0)
                result.ast = nanAsNull(fn("ifNull", result.ast, lit(Field(0.0))));
            result.setDeterminedQType(QType::Float);
            return result;
        };
        auto pair_aggregate = [](const String & function)
        {
            return [function](Call & c)
            {
                c.expectArgs(2);
                QValue x = c.scalarArg(0);
                QValue y = c.scalarArg(1);
                if (x.kind == QValueKind::Column && y.kind == QValueKind::Column)
                {
                    /// A NaN (as the correlation of a constant series, `1 1 1 cor 1 3 9`) is the q null.
                    QValue result = QCompiler::scalar(nanAsNull(
                        fn(function, c.compiler.columnForAggregation(x, c.scope), c.compiler.columnForAggregation(y, c.scope))));
                    result.aggregated = true;
                    result.setDeterminedQType(QType::Float);
                    return result;
                }
                if (x.isList() && y.isList())
                {
                    ASTPtr reduced = fn("arrayReduce", ASTs{lit(Field(function)), x.ast, y.ast});
                    QValue result = QCompiler::scalar(x.depth == 1 ? nanAsNull(std::move(reduced)) : std::move(reduced), x.depth - 1);
                    result.aggregated = x.aggregated || y.aggregated;
                    result.setDeterminedQType(QType::Float);
                    return result;
                }
                c.fail(ErrorCodes::TYPE_MISMATCH, "expected two columns or two lists");
            };
        };
        h["cor"] = pair_aggregate("corr");
        h["cov"] = pair_aggregate("covarPop");
        h["scov"] = pair_aggregate("covarSamp");

        /// Lists.
        h["til"] = [](Call & c)
        {
            c.expectArgs(1);
            QValue result = c.compiler.atomic(c.name, {c.scalarArg(0)}, [](const ASTs & asts) { return fn("range", asts[0]); }, c.scope);
            result.depth += 1;
            result.setDeterminedQType(QType::Long);
            return result;
        };
        h["distinct"] = [](Call & c)
        {
            c.expectArgs(1);
            if (c.arg(0).kind == QValueKind::Table)
            {
                QSelectBuilder builder = selectColumns(*c.arg(0).table);
                builder.distinct = true;
                return tableValue(c.compiler, builder.build());
            }
            return listFunction(c, [&](ASTPtr list) { return distinctKeepingNulls(c.compiler, list); });
        };
        /// A null of q is less than every other value, so the nulls are the first in the ascending order
        /// (and the last in the descending one, where `arrayReverseSort` puts them).
        h["asc"] = [](Call & c)
        {
            return listFunction(c,
                [&](ASTPtr list)
                {
                    String item = c.compiler.newLambdaParameter();
                    return fn("arraySort", makeLambda({item}, fn("tuple", fn("isNotNull", ident(item)), ident(item))), list);
                });
        };
        h["desc"] = [](Call & c) { return listFunction(c, [](ASTPtr list) { return fn("arrayReverseSort", list); }); };
        h["reverse"] = [](Call & c)
        {
            c.expectArgs(1);
            QValue value = c.scalarArg(0);
            if (value.is_string && value.depth == 0)
                return unary(c, "reverseUTF8", std::nullopt, true, true);
            return listFunction(c, [](ASTPtr list) { return fn("arrayReverse", list); });
        };
        auto grade = [](bool descending)
        {
            return [descending](Call & c)
            {
                /// The grade is a list of indices, whatever the items of the list are.
                QValue result = listFunction(c,
                    [&](ASTPtr list)
                    {
                        String index = c.compiler.newLambdaParameter();
                        String item = c.compiler.newLambdaParameter();
                        /// The nulls are the first in the ascending order, as for `asc`, and the last in the descending one.
                        /// The sort of ClickHouse is not stable, while the equal items keep their order in a grade of q,
                        /// so the index is the last part of the key.
                        ASTPtr key = descending
                            ? fn("tuple", fn("isNotNull", ident(item)), ident(item), fn("negate", ident(index)))
                            : fn("tuple", fn("isNotNull", ident(item)), ident(item), ident(index));
                        ASTPtr sorted = fn(descending ? "arrayReverseSort" : "arraySort",
                            makeLambda({index, item}, key), fn("arrayEnumerate", list), list);
                        String position = c.compiler.newLambdaParameter();
                        return fn("arrayMap", makeLambda({position}, fn("minus", ident(position), one())), sorted);
                    }, /* returns_items = */ false);
                if (result.depth > 0 || result.kind == QValueKind::Column)
                {
                    result.is_string = false;
                    result.setDeterminedQType(QType::Long);
                }
                return result;
            };
        };
        h["iasc"] = grade(false);
        h["idesc"] = grade(true);
        h["where"] = [](Call & c) { return h_where(c); };
        h["enlist"] = [](Call & c)
        {
            QValues values;
            for (size_t i = 0; i < c.args.size(); ++i)
                values.push_back(c.scalarArg(i));
            if (values.empty())
                c.fail(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "expected an argument");
            QValue result = values[0];
            ASTs items;
            for (auto & value : values)
            {
                if (value.depth != values[0].depth || value.kind != values[0].kind)
                    c.unsupported("Lists of items of different shapes");
                result.aggregated |= value.aggregated;
                result.windowed |= value.windowed;
                items.push_back(value.ast);
            }
            result.ast = fn("array", items);
            result.depth += 1;
            result.is_string = values[0].is_string;
            return result;
        };
        h["raze"] = [](Call & c)
        {
            c.expectArgs(1);
            QValue value = c.scalarArg(0);
            if (value.kind == QValueKind::Column)
            {
                if (value.depth != 1)
                    c.unsupported("raze of a column of atoms");
                QValue result = QCompiler::scalar(fn("groupArrayArray", c.compiler.columnForAggregation(value, c.scope)), 1);
                result.aggregated = true;
                result.qtype = value.qtype;
                result.is_string = value.is_string;
                return result;
            }
            if (value.depth < 2)
                return value;
            if (value.depth > 2)
                c.unsupported("raze of lists nested deeper than two levels");
            QValue result = value;
            result.ast = fn("arrayFlatten", value.ast);
            result.depth = 1;
            return result;
        };

        /// Uniform functions.
        /// The running sums take a null for zero. The running maximum and minimum skip the nulls like the aggregates do.
        h["sums"] = [](Call & c)
        {
            c.expectArgs(1);
            QValue result = uniform(c,
                [&](ASTPtr column)
                {
                    return c.compiler.makeWindowFunction("sum", {fn("ifNull", std::move(column), lit(Field(static_cast<UInt64>(0))))}, c.scope, std::nullopt, 0);
                },
                [&](ASTPtr list) { return fn("arrayCumSum", nullsAsZeros(c.compiler, std::move(list))); });
            if (result.ast != c.arg(0).ast)
                result.qtype = sumType(result.qtype);
            floatNansAsNulls(c.compiler, result, c.arg(0));
            return result;
        };
        auto running = [](const String & function)
        {
            return [function](Call & c)
            {
                c.expectArgs(1);
                /// The running minimum or maximum of the nulls at the start is the identity of `min` or `max`.
                ASTPtr identity = c.arg(0).depth <= 1 ? extremumIdentity(c.arg(0), function == "min") : nullptr;
                return uniform(c,
                    [&](ASTPtr column)
                    {
                        ASTPtr result = c.compiler.makeWindowFunction(function, {column}, c.scope, std::nullopt, 0);
                        return identity ? fn("ifNull", std::move(result), identity) : result;
                    },
                    [&](ASTPtr list)
                    {
                        ASTPtr result = reduceInRanges(c.compiler, function, list, [](ASTPtr index) { return fn("tuple", one(), std::move(index)); });
                        if (!identity)
                            return result;
                        String item = c.compiler.newLambdaParameter();
                        return fn("arrayMap", makeLambda({item}, fn("ifNull", ident(item), identity)), std::move(result));
                    });
            };
        };
        h["maxs"] = running("max");
        h["mins"] = running("min");
        h["prds"] = [](Call & c)
        {
            c.expectArgs(1);
            bool integer = hasIntegerItems(c.arg(0));
            QValue result = uniform(c,
                [&](ASTPtr column)
                {
                    ASTPtr prefix = c.compiler.makeWindowFunction("groupArray", {column}, c.scope, std::nullopt, 0);
                    if (!integer)
                        return fn("arrayProduct", std::move(prefix));
                    String accumulator = c.compiler.newLambdaParameter();
                    String item = c.compiler.newLambdaParameter();
                    return fn("arrayFold", makeLambda({accumulator, item}, fn("multiply", ident(accumulator), fn("toInt64", ident(item)))),
                        std::move(prefix), fn("toInt64", one()));
                },
                [&](ASTPtr list) { return runningProducts(c.compiler, std::move(list), integer); });
            if (integer && result.ast != c.arg(0).ast)
                result.qtype = sumType(result.qtype);
            if (!integer)
                floatNansAsNulls(c.compiler, result, c.arg(0));
            return result;
        };
        /// A shift (`prev`, `next`, `xprev`) brings a null in place of an item that is missing. The null of a symbol
        /// is an empty string, not a `NULL`, and so is the empty string of a list of strings. The missing item of a list
        /// of lists is an empty list: `count each prev (1 2;3 4)` is `0 2`.
        auto shifted_null = [](const QValue & value)
        {
            /// A list of lists of symbols or of strings is a list of lists too: ``prev (`a`b;`c`d)`` is ``(();`a`b)``.
            if (value.kind != QValueKind::Column && value.depth >= 2)
                return lit(Field(Array()));
            if (isSymbol(value) || value.is_string)
                return lit(Field(String()));
            return lit(Field());
        };
        auto shift_in_frame = [](Call & c, const String & function, ASTPtr column, UInt64 n, ASTPtr null, UInt64 preceding, UInt64 following)
        {
            const auto * literal = null->as<ASTLiteral>();
            if (literal && literal->value.isNull())
                return c.compiler.makeWindowFunction(function, {fn("toNullable", column), lit(Field(n))}, c.scope, preceding, following);
            return c.compiler.makeWindowFunction(function, {column, lit(Field(n)), null}, c.scope, preceding, following);
        };
        auto lag = [shift_in_frame](Call & c, ASTPtr column, UInt64 n, ASTPtr null)
        {
            return shift_in_frame(c, "lagInFrame", std::move(column), n, std::move(null), n, 0);
        };
        h["prev"] = [lag, shifted_null](Call & c)
        {
            c.expectArgs(1);
            ASTPtr null = shifted_null(c.arg(0));
            return uniform(c, [&](ASTPtr column) { return lag(c, column, 1, null); },
                [&](ASTPtr list) { return mapWithIndex(c.compiler, list, [&](ASTPtr, ASTPtr index) { return previousItem(list, index, null); }); });
        };
        h["next"] = [shift_in_frame, shifted_null](Call & c)
        {
            c.expectArgs(1);
            ASTPtr null = shifted_null(c.arg(0));
            return uniform(c,
                [&](ASTPtr column) { return shift_in_frame(c, "leadInFrame", column, 1, null, 0, 1); },
                [&](ASTPtr list)
                {
                    return mapWithIndex(c.compiler, list,
                        [&](ASTPtr, ASTPtr index)
                        {
                            return fn("if", fn("equals", index, fn("length", list)), null, fn("arrayElement", list, fn("plus", index, one())));
                        });
                });
        };
        h["xprev"] = [lag, shifted_null](Call & c)
        {
            c.expectArgs(2);
            auto n = constantInt(c.arg(0));
            if (!n || *n < 0)
                c.fail(ErrorCodes::BAD_ARGUMENTS, "the shift must be a non-negative integer literal");
            UInt64 shift = static_cast<UInt64>(*n);
            ASTPtr null = shifted_null(c.arg(1));
            return uniform(c, [&](ASTPtr column) { return lag(c, column, shift, null); },
                [&](ASTPtr list)
                {
                    return mapWithIndex(c.compiler, list,
                        [&](ASTPtr, ASTPtr index)
                        {
                            return fn("if", fn("lessOrEquals", index, lit(Field(shift))), null,
                                fn("arrayElement", list, fn("minus", index, lit(Field(shift)))));
                        });
                });
        };
        /// The predecessor of the first item (of the first row) is the identity of the operation: 0 for `deltas`
        /// and 1 for `ratios`. Only the first one: a null among the items is the predecessor of the next item as it is.
        auto predecessor = [lag](Call & c, ASTPtr column, ASTPtr first)
        {
            ASTPtr position = c.compiler.makeWindowFunction("count", {}, c.scope, std::nullopt, 0);
            return fn("if", fn("equals", std::move(position), one()), std::move(first), lag(c, column, 1, lit(Field())));
        };
        h["deltas"] = [predecessor](Call & c)
        {
            c.expectArgs(1);
            auto zero = [] { return lit(Field(static_cast<UInt64>(0))); };
            /// `minus` of ClickHouse does not take two dates, and a month is a date there: the differences of dates and
            /// of months are the differences of their counts of days and months, as for `-` of two of them.
            /// The differences of timestamps are timespans: the first one is the timespan since 2000.01.01, the origin of q.
            /// The differences of datetimes are floats, the counts of days, as for `-` of two datetimes.
            std::optional<QType> qtype = c.scalarArg(0).qtype;
            bool timestamps = qtype == QType::Timestamp;
            bool datetimes = qtype == QType::Datetime;
            bool counts = qtype == QType::Date || qtype == QType::Month || timestamps || datetimes;
            /// The difference of two infinities of floats is the q null, as for `-` (see `arithmetic`): `deltas 0w 0w` is `0w 0n`.
            bool floating = qtype == QType::Float || qtype == QType::Real || datetimes;
            auto number = [&](ASTPtr value) { return counts ? temporalToNumber(std::move(value), *qtype, c) : value; };
            auto difference = [&](ASTPtr difference_of_numbers)
            {
                if (timestamps)
                    return numberToTemporal(std::move(difference_of_numbers), QType::Timespan, c);
                return floating ? nanAsNull(std::move(difference_of_numbers)) : difference_of_numbers;
            };
            QValue result = uniform(c,
                [&](ASTPtr column)
                {
                    ASTPtr count = number(column);
                    return difference(fn("minus", count, predecessor(c, count, zero())));
                },
                [&](ASTPtr list)
                {
                    if (counts)
                    {
                        String item = c.compiler.newLambdaParameter();
                        list = fn("arrayMap", makeLambda({item}, number(ident(item))), list);
                    }
                    return mapWithIndex(c.compiler, list,
                        [&](ASTPtr item, ASTPtr index) { return difference(fn("minus", item, previousItem(list, index, zero()))); });
                });
            if (counts && (result.kind == QValueKind::Column || result.depth > 0))
                result.qtype = timestamps ? QType::Timespan : (datetimes ? QType::Float : QType::Int);
            else
                /// The differences of booleans, bytes, and shorts are ints, as their arithmetic: `deltas 10b` is `1 -1i`.
                result.qtype = sumType(result.qtype);
            return result;
        };
        /// `__qprior[first; x]`: the predecessors of the items of `x`, with `first` (an atom) as the predecessor of the first
        /// item: the right argument of each-prior (`f':`) for an operator with a known identity, such as `+':` and `*':`.
        /// Not a name of q.
        h["__qprior"] = [predecessor](Call & c)
        {
            c.expectArgs(2);
            ASTPtr first = c.scalarArg(0).ast;
            return uniform(c, [&](ASTPtr column) { return predecessor(c, column, first); },
                [&](ASTPtr list)
                {
                    return mapWithIndex(c.compiler, list, [&](ASTPtr, ASTPtr index) { return previousItem(list, index, first); });
                });
        };
        h["ratios"] = [predecessor](Call & c)
        {
            c.expectArgs(1);
            QValue result = uniform(c, [&](ASTPtr column) { return ratio(column, predecessor(c, column, one())); },
                [&](ASTPtr list)
                {
                    return mapWithIndex(c.compiler, list,
                        [&](ASTPtr item, ASTPtr index) { return ratio(item, previousItem(list, index, one())); });
                });
            /// The ratios are floats, whatever the type of the items: `ratios 01b` is `0 0w`.
            result.setDeterminedQType(QType::Float);
            return result;
        };
        h["differ"] = [lag](Call & c)
        {
            c.expectArgs(1);
            /// The first item always differs, and the others are compared with their predecessors by the rules of q:
            /// a null does not differ from a null.
            QValue result = uniform(c,
                [&](ASTPtr column)
                {
                    ASTPtr position = c.compiler.makeWindowFunction("count", {}, c.scope, std::nullopt, 0);
                    return fn("if", fn("equals", std::move(position), one()), one(), compare("notEquals", column, lag(c, column, 1, lit(Field())), false));
                },
                [&](ASTPtr list)
                {
                    return mapWithIndex(c.compiler, list,
                        [&](ASTPtr item, ASTPtr index)
                        {
                            return fn("if", fn("equals", index, one()), one(), compare("notEquals", item, previousItem(list, index), false));
                        });
                });
            result.setDeterminedQType(QType::Boolean);
            return result;
        };
        h["fills"] = [](Call & c)
        {
            c.expectArgs(1);
            bool symbol = isSymbol(c.arg(0));
            return uniform(c,
                [&](ASTPtr column)
                {
                    if (!symbol)
                        return c.compiler.makeWindowFunction("anyLast", {column}, c.scope, std::nullopt, 0);
                    /// `anyLast` skips the `NULL`s, and the null of a symbol is an empty string.
                    ASTPtr last = c.compiler.makeWindowFunction("anyLast", {fn("nullIf", column, lit(Field(String())))}, c.scope, std::nullopt, 0);
                    return fn("ifNull", last, lit(Field(String())));
                },
                [&](ASTPtr list)
                {
                    String item = c.compiler.newLambdaParameter();
                    return fn("arrayFill", makeLambda({item}, fn("not", isQNull(ident(item), symbol))), list);
                });
        };
        h["mavg"] = [](Call & c) { return movingWindow(c, "avg"); };
        h["msum"] = [](Call & c) { return movingWindow(c, "sum"); };
        h["mmax"] = [](Call & c) { return movingWindow(c, "max"); };
        h["mmin"] = [](Call & c) { return movingWindow(c, "min"); };
        h["mcount"] = [](Call & c) { return movingWindow(c, "count"); };
        h["mdev"] = [](Call & c)
        {
            return movingWindow(c, "stddevPop");
        };

        /// Adverbs as keywords.
        auto adverb = [](const String & name)
        {
            return [name](Call & c)
            {
                c.expectArgs(2);
                if (c.arg(0).kind != QValueKind::Function)
                    c.fail(ErrorCodes::TYPE_MISMATCH, "the left argument must be a function");
                QFunction derived;
                derived.adverb = name;
                derived.operand = c.arg(0).function;
                return c.compiler.applyDerived(derived, {c.arg(1)}, c.env, c.scope, c.offset);
            };
        };
        h["each"] = adverb("'");
        h["peach"] = adverb("'");
        h["over"] = adverb("/");
        h["scan"] = adverb("\\");
        h["prior"] = adverb("':");

        /// Tables.
        h["cols"] = [](Call & c)
        {
            c.expectArgs(1);
            const QTable & table = c.tableArg(0);
            ASTs names;
            for (const auto & column : table.columns)
                names.push_back(lit(Field(column.name)));
            QValue result = QCompiler::scalar(fn("array", names), 1);
            result.setDeterminedQType(QType::Symbol);
            return result;
        };
        h["meta"] = [](Call & c)
        {
            c.expectArgs(1);
            return metaTable(c, c.tableArg(0));
        };
        h["keys"] = [](Call & c)
        {
            c.expectArgs(1);
            const QTable & table = c.tableArg(0);
            ASTs names;
            for (const auto & key : table.keys)
                names.push_back(lit(Field(key)));
            QValue result = QCompiler::scalar(fn("array", names), 1);
            result.setDeterminedQType(QType::Symbol);
            return result;
        };
        h["key"] = [](Call & c)
        {
            c.expectArgs(1);
            if (c.arg(0).kind == QValueKind::Dictionary)
                return c.arg(0).dictionary->first;
            const QTable & table = c.tableArg(0);
            if (table.keys.empty())
                c.fail(ErrorCodes::TYPE_MISMATCH, "the table is not keyed");
            QSelectBuilder builder;
            builder.from = table.table_expression;
            for (const auto & key : table.keys)
                builder.select.push_back(ident(key));
            return tableValue(c.compiler, builder.build());
        };
        h["value"] = [](Call & c)
        {
            c.expectArgs(1);
            if (c.arg(0).kind == QValueKind::Dictionary)
                return c.arg(0).dictionary->second;
            const QTable & table = c.tableArg(0);
            std::unordered_set<String> keys(table.keys.begin(), table.keys.end());
            QSelectBuilder builder;
            builder.from = table.table_expression;
            for (const auto & column : table.columns)
                if (!keys.contains(column.name))
                    builder.select.push_back(ident(column.name));
            return tableValue(c.compiler, builder.build());
        };
        h["flip"] = [](Call & c)
        {
            c.expectArgs(1);
            if (c.arg(0).kind != QValueKind::Dictionary)
                c.unsupported("flip of a value that is not a dictionary of symbols to lists");
            const auto & [keys, values] = *c.arg(0).dictionary;
            auto names = constantSymbols(keys);
            const auto * array = values.ast->as<ASTFunction>();
            if (!names || !array || array->name != "array" || array->arguments->children.size() != names->size())
                c.unsupported("flip of a dictionary that is not a literal");
            QSelectBuilder inner;
            QSelectBuilder outer;
            for (size_t i = 0; i < names->size(); ++i)
            {
                inner.select.push_back(withAlias(array->arguments->children[i], (*names)[i]));
                outer.select.push_back(ident((*names)[i]));
                if (values.depth > 1)
                    outer.array_join.push_back(ident((*names)[i]));
            }
            /// The columns keep the q type of their values, as in a table literal: strings stay strings, not symbols, and
            /// months stay months, not dates. The values have a single q type for all the columns when it is exact (all
            /// the lists have the same type), when all of them are strings, or when there is only one column.
            QTypes qtypes;
            if (values.qtype && (names->size() == 1 || values.qtype_is_exact || values.is_string))
                for (const auto & name : *names)
                    qtypes[name] = values.is_string ? QType::Char : *values.qtype;
            if (outer.array_join.empty())
                return c.compiler.makeTable(inner.build(), {}, qtypes);
            outer.from = makeSubqueryTableExpression(inner.build());
            return c.compiler.makeTable(outer.build(), {}, qtypes);
        };
        h["xasc"] = [](Call & c)
        {
            c.expectArgs(2);
            auto columns = constantSymbols(c.arg(0));
            if (!columns)
                c.fail(ErrorCodes::TYPE_MISMATCH, "the left argument must be the symbols of the columns");
            return sortTable(c, *columns, c.tableArg(1), false);
        };
        h["xdesc"] = [](Call & c)
        {
            c.expectArgs(2);
            auto columns = constantSymbols(c.arg(0));
            if (!columns)
                c.fail(ErrorCodes::TYPE_MISMATCH, "the left argument must be the symbols of the columns");
            return sortTable(c, *columns, c.tableArg(1), true);
        };
        h["xkey"] = [](Call & c)
        {
            c.expectArgs(2);
            const QTable & table = c.tableArg(1);
            Strings keys;
            if (const auto * array = c.arg(0).ast ? c.arg(0).ast->as<ASTFunction>() : nullptr; array && array->name == "array" && array->arguments->children.empty())
                keys = {};
            else if (auto columns = constantSymbols(c.arg(0)))
                keys = *columns;
            else
                c.fail(ErrorCodes::TYPE_MISMATCH, "the left argument must be the symbols of the key columns");
            return keyTable(c, keys, table);
        };
        h["xcol"] = [](Call & c)
        {
            c.expectArgs(2);
            auto names = constantSymbols(c.arg(0));
            if (!names)
                c.fail(ErrorCodes::TYPE_MISMATCH, "the left argument must be the symbols of the new names");
            const QTable & table = c.tableArg(1);
            if (names->size() > table.columns.size())
                c.fail(ErrorCodes::BAD_ARGUMENTS, "too many names");
            QSelectBuilder builder;
            builder.from = table.table_expression;
            Names keys;
            QTypes qtypes;
            size_t i = 0;
            for (const auto & column : table.columns)
            {
                String name = i < names->size() ? (*names)[i] : column.name;
                builder.select.push_back(withAlias(ident(column.name), name));
                if (std::find(table.keys.begin(), table.keys.end(), column.name) != table.keys.end())
                    keys.push_back(name);
                if (auto it = table.qtypes.find(column.name); it != table.qtypes.end())
                    qtypes[name] = it->second;
                ++i;
            }
            c.renames_columns = true;
            return QCompiler::withQTypes(tableValue(c.compiler, builder.build(), keys), qtypes);
        };
        h["xcols"] = [](Call & c)
        {
            c.expectArgs(2);
            auto names = constantSymbols(c.arg(0));
            if (!names)
                c.fail(ErrorCodes::TYPE_MISMATCH, "the left argument must be the symbols of the columns");
            const QTable & table = c.tableArg(1);
            QSelectBuilder builder;
            builder.from = table.table_expression;
            std::unordered_set<String> first(names->begin(), names->end());
            for (const auto & name : *names)
            {
                if (!hasColumn(table, name))
                    c.fail(ErrorCodes::UNKNOWN_IDENTIFIER, fmt::format("unknown column '{}'", name));
                builder.select.push_back(ident(name));
            }
            for (const auto & column : table.columns)
                if (!first.contains(column.name))
                    builder.select.push_back(ident(column.name));
            return tableValue(c.compiler, builder.build());
        };
        h["lj"] = [](Call & c)
        {
            c.expectArgs(2);
            return joinTables(c, QJoinKind::Left, c.tableArg(0), c.tableArg(1), c.tableArg(1).keys);
        };
        h["ljf"] = [](Call & c)
        {
            c.expectArgs(2);
            return joinTables(c, QJoinKind::Left, c.tableArg(0), c.tableArg(1), c.tableArg(1).keys, false, true);
        };
        h["ij"] = [](Call & c)
        {
            c.expectArgs(2);
            return joinTables(c, QJoinKind::Inner, c.tableArg(0), c.tableArg(1), c.tableArg(1).keys);
        };
        h["ijf"] = [](Call & c)
        {
            c.expectArgs(2);
            return joinTables(c, QJoinKind::Inner, c.tableArg(0), c.tableArg(1), c.tableArg(1).keys, false, true);
        };
        h["ej"] = [](Call & c)
        {
            c.expectArgs(3);
            auto keys = constantSymbols(c.arg(0));
            if (!keys)
                c.fail(ErrorCodes::TYPE_MISMATCH, "the first argument must be the symbols of the key columns");
            return joinTables(c, QJoinKind::Equi, c.tableArg(1), c.tableArg(2), Names(keys->begin(), keys->end()));
        };
        h["aj"] = [](Call & c) { return asOfJoin(c, false); };
        h["aj0"] = [](Call & c) { return asOfJoin(c, true); };
        h["uj"] = [](Call & c)
        {
            c.expectArgs(2);
            return unionJoin(c, c.tableArg(0), c.tableArg(1), false);
        };
        h["ujf"] = [](Call & c)
        {
            c.expectArgs(2);
            return unionJoin(c, c.tableArg(0), c.tableArg(1), true);
        };
        h["cross"] = [](Call & c)
        {
            c.expectArgs(2);
            if (c.arg(0).kind != QValueKind::Table || c.arg(1).kind != QValueKind::Table)
            {
                QValue left = c.scalarArg(0);
                QValue right = c.scalarArg(1);
                if (!left.isList() || !right.isList())
                    c.unsupported("cross of values that are not lists");
                String a = c.compiler.newLambdaParameter();
                String b = c.compiler.newLambdaParameter();
                /// A list of the pairs for each item of the left list, and these lists joined together. Only this outer
                /// layer is flattened: `arrayFlatten` would dissolve the pairs as well.
                ASTPtr pairs = fn("arrayReduce", lit(Field(String("groupArrayArray"))),
                    fn("arrayMap", makeLambda({a}, fn("arrayMap", makeLambda({b}, fn("array", ident(a), ident(b))), right.ast)), left.ast));
                QValue result = QCompiler::scalar(pairs, left.depth + 1);
                result.aggregated = left.aggregated || right.aggregated;
                result.qtype = left.qtype;
                /// The pairs have an exact q type when both lists have the same one.
                result.qtype_is_exact = result.qtype && left.qtype == right.qtype && left.qtype_is_exact && right.qtype_is_exact;
                /// The pairs are lists of strings when both lists are.
                result.is_string = left.is_string && right.is_string;
                return result;
            }
            const QTable & left = c.tableArg(0);
            const QTable & right = c.tableArg(1);
            /// The result is in the order of the rows of the left table, and then of the right one,
            /// while a `CROSS JOIN` gives no order (the tables can be swapped), so the rows are numbered.
            QSelectBuilder left_numbered = selectColumns(left);
            left_numbered.select.push_back(withAlias(fn("rowNumberInAllBlocks", ASTs{}), "__qrow"));
            QSelectBuilder right_numbered = selectColumns(right);
            right_numbered.select.push_back(withAlias(fn("rowNumberInAllBlocks", ASTs{}), "__qrow"));
            QSelectBuilder builder;
            builder.from = makeSubqueryTableExpression(left_numbered.build(), "__ql");
            auto table_join = make_intrusive<ASTTableJoin>();
            table_join->kind = JoinKind::Cross;
            builder.joins.emplace_back(makeSubqueryTableExpression(right_numbered.build(), "__qr"), table_join);
            builder.order_by.emplace_back(qualified("__ql", "__qrow"), false);
            builder.order_by.emplace_back(qualified("__qr", "__qrow"), false);
            for (const auto & column : left.columns)
                builder.select.push_back(withAlias(qualified("__ql", column.name), column.name));
            for (const auto & column : right.columns)
            {
                if (hasColumn(left, column.name))
                    c.fail(ErrorCodes::BAD_ARGUMENTS, fmt::format("both tables have the column '{}'", column.name));
                builder.select.push_back(withAlias(qualified("__qr", column.name), column.name));
            }
            return tableValue(c.compiler, builder.build());
        };
        h["sublist"] = [](Call & c)
        {
            c.expectArgs(2);
            QValue range = c.scalarArg(0);
            QValue list = c.scalarArg(1);
            if (list.kind == QValueKind::Table || list.depth == 0)
                c.unsupported("sublist of a value that is not a list");
            QValue result = list;
            if (range.depth == 1)
                result.ast = fn("arraySlice", list.ast, fn("plus", fn("arrayElement", range.ast, one()), one()),
                    fn("arrayElement", range.ast, lit(Field(static_cast<UInt64>(2)))));
            else if (auto n = constantInt(range); n && *n < 0)
                result.ast = fn("arraySlice", list.ast, lit(Field(*n)));
            else if (n)
                result.ast = fn("arraySlice", list.ast, one(), range.ast);
            else
                /// A count that is not a constant may be negative too: then it takes the items from the end.
                result.ast = fn("if", fn("less", range.ast, lit(Field(static_cast<Int64>(0)))),
                    fn("arraySlice", list.ast, range.ast), fn("arraySlice", list.ast, one(), range.ast));
            result.aggregated |= range.aggregated;
            return result;
        };
        h[".ch.sql"] = [](Call & c) { return sqlTable(c); };

        for (const char * name : {"insert", "upsert", "set", "group", "type", "value_unsupported", "ss", "rank", "ema", "cut", "rotate",
                 "lsq", "mmu", "inv", "xgroup", "xrank", "pj", "wj", "wj1", "binr", "dsave", "fkeys", "tables", "views", "gtime", "ltime",
                 "parse", "eval", "value_of", "get", "hopen", "hclose", "read0", "read1", "exit", "show", "system"})
        {
            String keyword = name;
            if (!h.contains(keyword))
                h[keyword] = [](Call & c) -> QValue { c.unsupported(fmt::format("The function '{}'", c.name)); };
        }
        return h;
    }();
    return map;
}

}

bool QCompiler::isBuiltin(const String & name)
{
    return handlers().contains(name);
}

size_t QCompiler::builtinArity(const String & name)
{
    static const std::unordered_set<String> binary = {
        "and", "or", "mod", "div", "xbar", "xexp", "xlog", "in", "within", "like", "sv", "vs", "bin", "except", "inter", "union",
        "wavg", "wsum", "cor", "cov", "scov", "xprev", "mavg", "msum", "mmax", "mmin", "mcount", "mdev", "each", "peach", "over",
        "scan", "prior", "xasc", "xdesc", "xkey", "xcol", "xcols", "lj", "ljf", "ij", "ijf", "uj", "ujf", "cross", "sublist",
    };
    static const std::unordered_set<String> ternary = {"aj", "aj0", "ej", "ssr"};
    if (binary.contains(name))
        return 2;
    if (ternary.contains(name))
        return 3;
    if (name.empty() || !isAlphaASCII(name[0]))
        return 0;
    return 1;
}

QValue QCompiler::callBuiltin(const String & name, QValues args, QEnvironment & env, QScope * scope, size_t offset)
{
    Call call{*this, name, args, env, scope, offset};

    /// Temporal accessors of columns: `time.hh`.
    if (!name.empty() && name[0] == '.' && !handlers().contains(name))
    {
        auto access = accessor(name.substr(1));
        if (!access)
            throwQError(ErrorCodes::UNKNOWN_IDENTIFIER, offset, fmt::format("Unknown field '{}' of a column", name.substr(1)));
        QValue result = atomic(name, {call.scalarArg(0)}, [&](const ASTs & asts) { return access->first(asts[0]); }, scope);
        result.setDeterminedQType(access->second);
        result.is_string = false;
        return result;
    }

    auto it = handlers().find(name);
    if (it == handlers().end())
        throwQError(ErrorCodes::UNKNOWN_IDENTIFIER, offset, fmt::format("Unknown function '{}'", name));
    QValue result = it->second(call);

    /// A table that a function makes of its argument tables (`n#t`, a join, a sort) keeps the q types of their columns
    /// that the types of ClickHouse do not tell: the columns go to the result under their names. If the argument tables
    /// do not agree about a name (a month in one of them and a date in another), it is not known whose column the result
    /// has, and the type of ClickHouse tells its q type.
    if (result.kind == QValueKind::Table && !call.renames_columns)
    {
        std::map<String, std::optional<QType>> seen;
        std::set<String> disagreed;
        for (const auto & arg : args)
        {
            if (arg.kind != QValueKind::Table || !arg.table)
                continue;
            for (const auto & column : arg.table->columns)
            {
                std::optional<QType> hint;
                if (auto found = arg.table->qtypes.find(column.name); found != arg.table->qtypes.end())
                    hint = found->second;
                auto [position, inserted] = seen.emplace(column.name, hint);
                if (!inserted && position->second != hint)
                    disagreed.insert(column.name);
            }
        }

        QTypes inherited;
        for (const auto & [column_name, hint] : seen)
            if (hint && !disagreed.contains(column_name))
                inherited.emplace(column_name, *hint);
        if (!inherited.empty())
            result = withQTypes(result, inherited);
    }
    return result;
}

}

}
