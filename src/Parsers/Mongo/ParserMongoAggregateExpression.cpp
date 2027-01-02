#include <Parsers/Mongo/ParserMongoAggregateExpression.h>

#include <algorithm>
#include <cctype>
#include <functional>
#include <limits>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include <Core/Field.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Mongo/MongoConstants.h>
#include <Parsers/Mongo/Utils.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <base/scope_guard.h>

#include <Common/re2.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
extern const int TOO_DEEP_AST;
}

namespace Mongo
{

namespace
{

std::string_view stringView(const rapidjson::Value & value)
{
    return {value.GetString(), value.GetStringLength()};
}

ASTPtr makeLiteral(Field value)
{
    return make_intrusive<ASTLiteral>(std::move(value));
}

ASTPtr makeNull()
{
    return makeLiteral(Field());
}

ASTPtr makeFunction(const std::string & name, ASTs arguments)
{
    auto function = makeASTFunction(name);
    for (auto & argument : arguments)
        function->arguments->children.push_back(std::move(argument));
    return function;
}

/// The arguments of an operator: Mongo lets an operator that takes a single argument spell it
/// either as the argument itself or as an array holding it.
ASTs parseArguments(const rapidjson::Value & value)
{
    ASTs arguments;
    if (value.IsArray())
    {
        arguments.reserve(value.Size());
        for (const auto & element : value.GetArray())
            arguments.push_back(parseMongoAggregateExpression(element));
    }
    else
        arguments.push_back(parseMongoAggregateExpression(value));
    return arguments;
}

ASTPtr parseMarkingBoolean(const rapidjson::Value & value);

/// The arguments of an operator, as `parseArguments`, each translated by `parseMarkingBoolean`, so
/// that a computed boolean such as a comparison is a `Bool` rather than the `UInt8` `0` or `1`.
/// For the operators whose result depends on whether an argument is a boolean, such as `$toString`.
ASTs parseArgumentsMarkingBoolean(const rapidjson::Value & value)
{
    ASTs arguments;
    if (value.IsArray())
    {
        arguments.reserve(value.Size());
        for (const auto & element : value.GetArray())
            arguments.push_back(parseMarkingBoolean(element));
    }
    else
        arguments.push_back(parseMarkingBoolean(value));
    return arguments;
}

void requireArgumentCount(std::string_view operator_name, const ASTs & arguments, size_t expected)
{
    if (arguments.size() != expected)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "'{}' takes {} arguments, got {}", operator_name, expected, arguments.size());
}

/// Operators that map onto a ClickHouse function of the same arity, argument for argument.
const UnorderedMapWithMemoryTracking<std::string_view, std::string> direct_functions = {
    {"$strLenBytes", "length"},
    {"$strLenCP", "lengthUTF8"},
    {"$abs", "abs"},
    {"$ceil", "ceil"},
    {"$floor", "floor"},
    {"$round", "roundBankers"},
    {"$trunc", "trunc"},
    {"$exp", "exp"},
    {"$reverseArray", "reverse"},
    {"$range", "range"},
    {"$concat", "concat"},
    {"$mod", "modulo"},
    {"$ifNull", "coalesce"},
};

struct DatePartFunction
{
    std::string function;
    /// The `mode` argument of the function, when it takes one.
    std::optional<UInt64> mode;
};

/** Operators that read a part of a date. Mongo reads it in UTC unless the `timezone` of the
  * operator says otherwise, while the ClickHouse functions read it in the time zone of the type
  * of the date, so the time zone is always passed. `$week` counts the weeks from Sunday, from
  * zero for the days before the first Sunday of the year, which is the mode 0 of `toWeek`.
  * `$dayOfWeek` numbers the days from Sunday as 1, `$isoDayOfWeek` from Monday as 1; those are
  * the modes 3 and 0 of `toDayOfWeek`.
  */
const UnorderedMapWithMemoryTracking<std::string_view, DatePartFunction> date_part_functions = {
    {"$year", {"toYear", {}}},
    {"$month", {"toMonth", {}}},
    {"$dayOfMonth", {"toDayOfMonth", {}}},
    {"$dayOfYear", {"toDayOfYear", {}}},
    {"$week", {"toWeek", 0}},
    {"$isoWeek", {"toISOWeek", {}}},
    {"$isoWeekYear", {"toISOYear", {}}},
    {"$hour", {"toHour", {}}},
    {"$minute", {"toMinute", {}}},
    {"$second", {"toSecond", {}}},
    {"$millisecond", {"toMillisecond", {}}},
    {"$dayOfWeek", {"toDayOfWeek", 3}},
    {"$isoDayOfWeek", {"toDayOfWeek", 0}},
};

/// Operators that fold their arguments with a binary function, see `makeBalancedFold` and `makeSequentialFloatFold`.
const UnorderedMapWithMemoryTracking<std::string_view, std::string> folded_functions = {
    {"$add", "plus"},
    {"$multiply", "multiply"},
};

/** The operands `[begin, end)` of an operator such as `$add`, folded with the binary `function`
  * into a balanced tree, keeping their order: `((a + b) + (c + d))` rather than `(((a + b) + c) + d)`.
  * The analyzer resolves an expression recursively, with a few kilobytes of stack per level, so a
  * chain of a hundred operands already exhausts the stack a query may use, while the depth of a
  * balanced tree is the logarithm of their number. The regrouping does not change the result of an
  * exact arithmetic - of integers, whose overflow is checked, or of decimals - but it does change
  * the rounding of a floating point one, see `makeSequentialFloatFold`.
  */
ASTPtr makeBalancedFold(const std::string & function, const ASTs & operands, size_t begin, size_t end)
{
    if (end - begin == 1)
        return operands[begin]->clone();
    size_t middle = begin + (end - begin) / 2;
    return makeASTFunction(function, makeBalancedFold(function, operands, begin, middle), makeBalancedFold(function, operands, middle, end));
}

ASTPtr makeRuntimeTypeName(const ASTPtr & value);
ASTPtr withValue(ASTPtr value, const std::function<ASTPtr(const ASTPtr &)> & body);

/** The operands of an operator such as `$add`, folded with the binary `function` one after another,
  * from the first to the last, as Mongo evaluates them: with doubles, `[1e16, 1.0, -1e16, 1.0]` add
  * up to `1`, while `(1e16 + 1) + (-1e16 + 1)` is `0`. Mongo also keeps an exact integer subtotal
  * until it reaches an operand that is not an integer, or until the subtotal leaves the range of a
  * 64-bit integer, and only then continues in doubles: `[9007199254740993, -9007199254740992, 0.0]`
  * is `1.0`, while the first operand alone is not a double. So the accumulator is a tuple of the
  * exact subtotal, the floating point one, and whether the latter is the one in use.
  * The fold is done by `arrayFold` over a flat array, so its depth does not grow with the number of
  * operands, see `makeBalancedFold`. Every value is `Nullable`, so that the accumulator keeps its
  * type when some of the operands are `Nullable` and others are not - or a `NULL` literal, of the
  * type `Nullable(Nothing)` - and a `NULL` operand gives a `NULL`. The result is a
  * `Nullable(Float64)`. Nothing here throws: `accurateCastOrNull` gives `NULL` for an operand that
  * is not an integer, whose exact value is not used.
  */
ASTPtr makeSequentialFloatFold(const std::string & function, const ASTs & operands)
{
    static const String accumulator_type = "Tuple(Nullable(Int128), Nullable(Float64), UInt8)";
    static const String operand_type = "Tuple(Nullable(Float64), Nullable(Int128), UInt8)";
    const auto element = [](const char * tuple, UInt64 index)
    {
        return makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>(tuple), makeLiteral(Field(index)));
    };
    const auto make_tuple = [](ASTPtr first, ASTPtr second, ASTPtr third, const String & type)
    {
        return makeASTFunction(
            "CAST",
            makeASTFunction("tuple", std::move(first), std::move(second), std::move(third)),
            makeLiteral(Field(type)));
    };

    ASTs values;
    values.reserve(operands.size());
    for (const auto & operand : operands)
    {
        /// The type of a `Dynamic` is the one of its value, see `makeRuntimeTypeName`.
        auto is_integer = makeASTFunction(
            "match", makeRuntimeTypeName(operand), makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*U?Int)"))));
        values.push_back(make_tuple(
            makeASTFunction("CAST", operand->clone(), makeLiteral(Field(String("Nullable(Float64)")))),
            makeASTFunction("accurateCastOrNull", operand->clone(), makeLiteral(Field(String("Int128")))),
            std::move(is_integer),
            operand_type));
    }

    const char * accumulator = "__mongo_fold_accumulator";
    const char * operand = "__mongo_fold_operand";
    /// The subtotal is within the range of a 64-bit integer, and an operand within the one of a
    /// `UInt64`, so neither their sum nor their product overflows an `Int128`.
    auto exact = makeASTFunction(function, element(accumulator, 1), element(operand, 2));
    auto exact_fits = makeASTFunction(
        "and",
        element(operand, 3),
        makeASTFunction("greaterOrEquals", exact->clone(), makeLiteral(Field(std::numeric_limits<Int64>::min()))),
        makeASTFunction("lessOrEquals", exact->clone(), makeLiteral(Field(std::numeric_limits<Int64>::max()))));
    /** The two operators promote the subtotal differently, as their evaluators in Mongo do. `$add`
      * converts the exact subtotal to a double when it reaches the first operand that is not an
      * integer, or when the subtotal leaves the range. `$multiply` keeps a product of doubles from
      * the first operand on, along with the exact one, and that product of doubles is the result
      * once it is not an integer: `[9007199254740993, 3, 1.0]` is `27021597764222976`, the product
      * of the operands as doubles, and not the exact `27021597764222979` converted to a double.
      */
    const bool is_multiply = function == "multiply";
    auto float_step = makeASTFunction(function, element(accumulator, 2), element(operand, 1));
    auto body = makeASTFunction(
        "multiIf",
        element(accumulator, 3),
        make_tuple(makeLiteral(Field(UInt64(0))), float_step->clone(), makeLiteral(Field(UInt64(1))), accumulator_type),
        std::move(exact_fits),
        make_tuple(
            exact->clone(), is_multiply ? float_step->clone() : makeLiteral(Field(UInt64(0))), makeLiteral(Field(UInt64(0))), accumulator_type),
        /// The first operand that is not an integer, or a subtotal out of the range: the subtotal
        /// becomes a double, as in Mongo.
        make_tuple(
            makeLiteral(Field(UInt64(0))),
            is_multiply ? float_step->clone()
                        : makeASTFunction(function, makeASTFunction("toFloat64", element(accumulator, 1)), element(operand, 1)),
            makeLiteral(Field(UInt64(1))),
            accumulator_type));

    /// The identity of the operation, so that the first operand is taken as it is.
    const UInt64 identity = is_multiply ? 1 : 0;
    auto initial = make_tuple(
        makeLiteral(Field(identity)), makeLiteral(Field(identity)), makeLiteral(Field(UInt64(0))), accumulator_type);
    auto parameters = makeASTFunction("tuple", make_intrusive<ASTIdentifier>(accumulator), make_intrusive<ASTIdentifier>(operand));
    auto folded = makeASTFunction(
        "arrayFold",
        makeASTFunction("lambda", std::move(parameters), std::move(body)),
        makeFunction("array", std::move(values)),
        std::move(initial));

    return withValue(std::move(folded), [](const ASTPtr & result)
    {
        auto get = [&](UInt64 index) { return makeASTFunction("tupleElement", result->clone(), makeLiteral(Field(index))); };
        return makeASTFunction("if", get(3), get(2), makeASTFunction("toFloat64", get(1)));
    });
}

/// A member of the document of an operator such as `$regexFind` or `$dateTrunc`.
const rapidjson::Value & requireMember(const rapidjson::Value & value, const char * name, std::string_view operator_name)
{
    if (!value.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '{}' must be a document", operator_name);
    auto it = value.FindMember(name);
    if (it == value.MemberEnd())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' must have a '{}' field", operator_name, name);
    return it->value;
}

/// `x -> <body>`, the shape a ClickHouse higher order function takes.
ASTPtr makeLambda(const std::string & parameter, ASTPtr body)
{
    auto parameters = makeASTFunction("tuple", make_intrusive<ASTIdentifier>(parameter));
    return makeASTFunction("lambda", std::move(parameters), std::move(body));
}

/** The identifier a variable `$$<name>` translates to. A variable and a field of the same name are
  * different things in Mongo - `$$x` is the variable, `$x` the field of the document - so the
  * variable gets an identifier no field path produces.
  */
std::string variableIdentifier(std::string_view name)
{
    return "__mongo_variable_" + std::string(name);
}

/// The name a `$map` or a `$filter` binds its element to, see `variableIdentifier`. Mongo writes it
/// as `$$<name>` and defaults it to `this`.
std::string parseVariableName(const rapidjson::Value & argument, const char * default_name)
{
    auto it = argument.FindMember("as");
    if (it == argument.MemberEnd())
        return variableIdentifier(default_name);
    if (!it->value.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'as' of a higher order operator must be a string");
    if (it->value.GetStringLength() == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'as' of a higher order operator must not be empty");
    return variableIdentifier(stringView(it->value));
}

/// The number of `withValue` bodies being built, which names their parameters apart.
thread_local size_t with_value_depth = 0;

/** `body` applied to the value of `value`, which the body may refer to any number of times while
  * `value` is still evaluated - and present in the query - once. A translation that refers to its
  * argument several times would otherwise copy it, and a nesting of such operators would grow
  * exponentially with its depth. A literal or an identifier is cheap to copy, and is passed as it
  * is; anything else is bound to the parameter of a lambda applied to a single element array.
  * The parameters of nested bodies are named by their depth, so that a body can refer to the
  * values of the enclosing ones.
  */
ASTPtr withValue(ASTPtr value, const std::function<ASTPtr(const ASTPtr &)> & body)
{
    if (value->as<ASTLiteral>() || value->as<ASTIdentifier>())
        return body(value);

    const std::string parameter = "__mongo_value_" + std::to_string(with_value_depth + 1);
    ASTPtr result;
    {
        ++with_value_depth;
        SCOPE_EXIT({ --with_value_depth; });
        result = body(make_intrusive<ASTIdentifier>(parameter));
    }
    return makeASTFunction(
        "arrayElement",
        makeASTFunction("arrayMap", makeLambda(parameter, std::move(result)), makeASTFunction("array", std::move(value))),
        makeLiteral(Field(UInt64(1))));
}

/// Whether the type of `value` is a date, which the analyzer folds into a constant.
ASTPtr makeIsDate(const ASTPtr & value)
{
    return makeASTFunction(
        "match",
        makeASTFunction("toTypeName", value->clone()),
        makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*(Date|DateTime))"))));
}

/// Whether the type of `value` is `Dynamic`, whose values carry types of their own. A constant.
ASTPtr makeIsDynamic(const ASTPtr & value)
{
    return makeASTFunction("startsWith", makeASTFunction("toTypeName", value->clone()), makeLiteral(Field(String("Dynamic"))));
}

/** Whether `value` is a `Dynamic` or a `Variant`, whose values carry types of their own, unlike the
  * other types, whose values are all of the type of the column. A constant.
  */
ASTPtr makeHasRuntimeType(const ASTPtr & value)
{
    return makeASTFunction("match", makeASTFunction("toTypeName", value->clone()), makeLiteral(Field(String("^(Dynamic|Variant)"))));
}

/** The name of the type of `value` in each row: the type it holds for a `Dynamic` or a `Variant` -
  * `None` for a `NULL` - and its own type otherwise, where it is the same constant `toTypeName` is.
  * A document whose first value of a field is `null` stores the field as `Dynamic`, and its later
  * values are of any type, so the category of such a value is only known when the query reads it. `dynamicType`
  * only accepts a `Dynamic`, so the value is cast to it, which is a no-op for a `Dynamic` and
  * analyzes for the other types too, which the condition then drops.
  */
ASTPtr makeRuntimeTypeName(const ASTPtr & value)
{
    return makeASTFunction(
        "if",
        makeHasRuntimeType(value),
        makeASTFunction("dynamicType", makeASTFunction("CAST", value->clone(), makeLiteral(Field(String("Dynamic"))))),
        makeASTFunction("toTypeName", value->clone()));
}

/** `value` as a `Dynamic` whose number, if it holds one, is of a single type for each value: an
  * `Int64` for an integer that fits it, also for a float or a decimal without a fractional part, a
  * `Float64` for any other number that it holds exactly, and the number as it is otherwise - a
  * `UInt64` above the range of `Int64` that `Float64` does not hold exactly, or a decimal with more
  * digits than a `Float64` has. Mongo compares numbers by value whatever their types, while a
  * `Dynamic` compares values of different types by the names of the types, so `has` and
  * `arrayDistinct` do not find the `Int64` `7` a wire insert stores in a field that starts with
  * `null` equal to the `UInt8` `7` of a literal, or the `$numberDecimal` `7.0` equal to `7`. A value
  * of any other type - a string, a boolean, a date - is kept as it is.
  *
  * A decimal is first converted to `Decimal(76, 38)`, which holds every `Decimal128` exactly - the
  * type of a `$numberDecimal` - so that it is one type whatever its scale. It is an integer when it
  * equals its truncation to `Int64`, and it is the `Float64` whose shortest text parses back to
  * it, the same nearest `Float64` an ordinary comparison of a decimal with a float converts it to.
  */
ASTPtr makeCanonicalDynamicNumber(const ASTPtr & value)
{
    auto dynamic = makeASTFunction("CAST", value->clone(), makeLiteral(Field(String("Dynamic"))));
    auto is_number = makeASTFunction(
        "match",
        makeASTFunction("dynamicType", dynamic->clone()),
        makeLiteral(Field(String(R"(^(U?Int(8|16|32|64)|B?Float(16|32|64))$)"))));
    auto as_integer = makeASTFunction("accurateCastOrNull", dynamic->clone(), makeLiteral(Field(String("Int64"))));
    auto as_float = makeASTFunction("accurateCastOrNull", dynamic->clone(), makeLiteral(Field(String("Float64"))));
    auto number = makeASTFunction(
        "multiIf",
        makeASTFunction("isNotNull", as_integer->clone()),
        makeASTFunction("CAST", as_integer->clone(), makeLiteral(Field(String("Dynamic")))),
        makeASTFunction("isNotNull", as_float->clone()),
        makeASTFunction("CAST", as_float->clone(), makeLiteral(Field(String("Dynamic")))),
        dynamic->clone());

    auto is_decimal = makeASTFunction(
        "match", makeASTFunction("dynamicType", dynamic->clone()), makeLiteral(Field(String(R"(^Decimal(32|64|128|256)?\()"))));
    auto wide_decimal = makeASTFunction("accurateCastOrNull", dynamic->clone(), makeLiteral(Field(String("Decimal(76, 38)"))));
    /// The decimal is clamped to the range of `Int64` before its conversion, because
    /// `accurateCastOrNull` of a decimal outside it throws instead of returning `NULL`
    /// (https://github.com/ClickHouse/ClickHouse/issues/132251). A clamped value differs from the
    /// decimal, so it is not taken for it.
    auto decimal_as_integer = makeASTFunction(
        "toInt64",
        makeASTFunction(
            "least",
            makeASTFunction("greatest", wide_decimal->clone(), makeLiteral(Field(std::numeric_limits<Int64>::min()))),
            makeLiteral(Field(std::numeric_limits<Int64>::max()))));
    /// The text of the decimal is parsed rather than the decimal converted, because the parser rounds
    /// to the nearest `Float64`, while the conversion of a `Decimal(76, 38)` makes `0.1` into
    /// `0.09999999999999999`.
    auto decimal_as_float = makeASTFunction("toFloat64OrNull", makeASTFunction("toString", wide_decimal->clone()));
    auto float_text_as_decimal = makeASTFunction(
        "toDecimal256OrNull", makeASTFunction("toString", decimal_as_float->clone()), makeLiteral(Field(UInt64(38))));
    /// Any other decimal is kept as the `Decimal(76, 38)`, so that equal values of different scales are
    /// one value: `Decimal(38, 20)` `0.12345678901234567890` and `Decimal(38, 21)`
    /// `0.123456789012345678900`. A decimal of a larger scale, which `Decimal(76, 38)` would truncate,
    /// or one outside its range, stays as it is. The scale is checked first, before the truncated
    /// `Decimal(76, 38)` is compared with an integer or a float: `1e-50` of `Decimal(76, 50)` would
    /// otherwise become the integer `0`.
    auto decimal_scale = makeASTFunction(
        "toUInt32OrZero",
        makeASTFunction("extract", makeASTFunction("dynamicType", dynamic->clone()), makeLiteral(Field(String(R"(, (\d+)\)$)")))));
    auto decimal = makeASTFunction(
        "multiIf",
        makeASTFunction("greater", std::move(decimal_scale), makeLiteral(Field(UInt64(38)))),
        dynamic->clone(),
        makeASTFunction("ifNull", makeASTFunction("equals", wide_decimal->clone(), decimal_as_integer->clone()), makeLiteral(Field(false))),
        makeASTFunction("CAST", decimal_as_integer->clone(), makeLiteral(Field(String("Dynamic")))),
        makeASTFunction("ifNull", makeASTFunction("equals", wide_decimal->clone(), float_text_as_decimal), makeLiteral(Field(false))),
        makeASTFunction("CAST", decimal_as_float->clone(), makeLiteral(Field(String("Dynamic")))),
        makeASTFunction("isNotNull", wide_decimal->clone()),
        makeASTFunction("CAST", wide_decimal->clone(), makeLiteral(Field(String("Dynamic")))),
        dynamic->clone());

    return makeASTFunction(
        "multiIf", std::move(is_number), std::move(number), std::move(is_decimal), std::move(decimal), std::move(dynamic));
}

/// Whether `value` is a `Dynamic` or an array of `Dynamic` elements, whose numbers are compared by
/// their types rather than by value, see `makeCanonicalDynamicValue`. A constant.
ASTPtr makeHasDynamic(const ASTPtr & value)
{
    return makeASTFunction("match", makeASTFunction("toTypeName", value->clone()), makeLiteral(Field(String(R"(^(Array\()?Dynamic)"))));
}

/** The array that the `Dynamic` `value` holds, in the rows where `is_array` holds, as an
  * `Array(Dynamic)` parsed from its text, and the empty array in other rows. The parser infers the types
  * of the elements from the text, at any depth, so the numbers of equal arrays get the same types:
  * an integer is an `Int64`, and any other number a `Float64`, a float of an integer value `7.0` is
  * written `7` and so an integer too. `CAST` cannot convert an array of arrays to `Array(Dynamic)` by
  * itself. A string keeps its quotes, and stays a string; so does a date, which is written quoted.
  */
ASTPtr makeArrayOfDynamicFromText(const ASTPtr & value, const ASTPtr & is_array)
{
    return makeASTFunction(
        "CAST",
        makeASTFunction("if", is_array->clone(), makeASTFunction("toString", value->clone()), makeLiteral(Field(String("[]")))),
        makeLiteral(Field(String("Array(Dynamic)"))));
}

/** Whether the text of the array that the `Dynamic` `value` holds is parsed back without losing a
  * digit, see `makeArrayOfDynamicFromText`. The parser takes a decimal for a `Float64`, which keeps
  * any decimal of at most 15 significant digits - `DBL_DIG` - and gives the same `Float64` as the
  * scalar form of the decimal, see `makeCanonicalDynamicNumber`. A decimal of more digits would
  * become equal to another one, so an array that holds a decimal - or a nested `Dynamic`, which may
  * hold one - is only parsed when none of its numbers has more digits. The text of a decimal has
  * no trailing zeros. A string of many digits in the array is taken for such a number, so that
  * array is compared as it is, too.
  *
  * A nested `Dynamic` may also hold a date, whose text is quoted as the text of a string is, so the
  * parser would take it for a string, which then equals a string of that text. So an array with a
  * nested `Dynamic` is only parsed when its text has no quoted string that looks like a date. A
  * string of that form in the array is taken for a date, so that array is compared as it is, too.
  */
ASTPtr makeArrayTextIsExact(const ASTPtr & value)
{
    auto has_no_long_number = makeASTFunction(
        "or",
        makeASTFunction(
            "not",
            makeASTFunction("match", makeASTFunction("dynamicType", value->clone()), makeLiteral(Field(String("Decimal|Dynamic"))))),
        makeASTFunction(
            "not",
            makeASTFunction(
                "match",
                makeASTFunction("toString", value->clone()),
                makeLiteral(Field(String(R"((?:^|[^0-9.])0*\.?0*[1-9](?:\.?[0-9]){15})"))))));
    auto has_no_date = makeASTFunction(
        "or",
        makeASTFunction("not", makeASTFunction("match", makeASTFunction("dynamicType", value->clone()), makeLiteral(Field(String("Dynamic"))))),
        makeASTFunction(
            "not",
            makeASTFunction(
                "match", makeASTFunction("toString", value->clone()), makeLiteral(Field(String(R"('[0-9]{4}-[0-9]{2}-[0-9]{2})"))))));
    return makeASTFunction("and", std::move(has_no_long_number), std::move(has_no_date));
}

/** Whether the `Dynamic` `value` holds an array that is converted to an `Array(Dynamic)` through its
  * text, see `makeArrayOfDynamicFromText`: an array of numbers, strings, booleans and nulls, also in
  * nested arrays, because the text of a document or a date would be parsed as another type - a date is
  * written quoted, as a string is - and only when its text is exact, see `makeArrayTextIsExact`.
  * `prefix` is the start of the name of the type it must hold. `value` is referred to several times.
  */
ASTPtr makeIsArrayConvertedThroughText(const ASTPtr & value, const char * prefix)
{
    const auto type = [](const char * name) { return makeLiteral(Field(String(name))); };
    return makeASTFunction(
        "and",
        makeASTFunction("startsWith", makeASTFunction("dynamicType", value->clone()), type(prefix)),
        makeASTFunction(
            "match",
            makeASTFunction("dynamicType", value->clone()),
            type(R"(^Array\((?:Array\(|Nullable\(|LowCardinality\(|Dynamic|Nothing|String|Bool|U?Int\d+|B?Float\d+|Decimal\d*\(\d+,[ ]\d+\)|\))*$)")),
        makeArrayTextIsExact(value));
}

/** The `Dynamic` element `element` of an array in the form of `makeCanonicalDynamicNumber`, where an
  * array that it holds is converted to an `Array(Dynamic)` through its text, see
  * `makeArrayOfDynamicFromText`: the `Int64` `7` that a wire insert stores in `[[null, 7]]` must equal
  * the `UInt8` `7` of the literal `[[null, 7]]`, at any depth. Only an array of numbers, strings,
  * booleans and nulls is converted, also in nested arrays, because the text of a document or a date
  * would be parsed as another type, and only when its text is exact, see `makeArrayTextIsExact`. The
  * element is the parameter of a lambda, so it is cheap to refer to.
  */
ASTPtr makeCanonicalDynamicElement(const ASTPtr & element)
{
    const auto type = [](const char * name) { return makeLiteral(Field(String(name))); };
    auto is_array = makeIsArrayConvertedThroughText(element, "Array(");
    return makeASTFunction(
        "if",
        is_array->clone(),
        makeASTFunction("CAST", makeArrayOfDynamicFromText(element, is_array), type("Dynamic")),
        makeCanonicalDynamicNumber(element));
}

/** `value` as a `Dynamic` in the form of `makeCanonicalDynamicNumber`, where an array - an
  * `Array(Dynamic)`, which a wire insert infers for an array that starts with a `null`, or an array a
  * `Dynamic` holds - has each of its elements in that form: Mongo compares arrays element by element,
  * and the `Int64` `7` that a wire insert stores in `[null, 7]` must equal the `7` of the literal
  * `[null, 7]`. A value that is not an array is wrapped into an array of itself to be converted to
  * `Array(Dynamic)`, which any value then analyzes for, and is taken out of it again:
  *
  *     if(isArray(d), CAST(arrayMap(e -> <canonical e>, elements), 'Dynamic'), arrayMap(...)[1])
  *     where elements = CAST(if(isArray(d), d, CAST([d], 'Dynamic')), 'Array(Dynamic)')
  *
  * The elements that are arrays themselves are converted through their text, see
  * `makeCanonicalDynamicElement`. So is an array of arrays itself, which `CAST` cannot convert to
  * `Array(Dynamic)`: it is replaced by an empty array before the `CAST` of the other rows.
  */
ASTPtr makeCanonicalDynamicValue(const ASTPtr & value)
{
    const auto type = [](const char * name) { return makeLiteral(Field(String(name))); };
    return withValue(makeASTFunction("CAST", value->clone(), type("Dynamic")), [&](const ASTPtr & dynamic)
    {
        const auto is_array = [&]
        { return makeASTFunction("startsWith", makeASTFunction("dynamicType", dynamic->clone()), type("Array(")); };
        auto is_array_of_arrays
            = makeASTFunction("startsWith", makeASTFunction("dynamicType", dynamic->clone()), type("Array(Array("));
        auto wrapped = makeASTFunction("CAST", makeASTFunction("array", dynamic->clone()), type("Dynamic"));
        auto other_elements = makeASTFunction(
            "CAST",
            makeASTFunction(
                "if",
                is_array_of_arrays->clone(),
                makeASTFunction("CAST", makeASTFunction("array"), type("Dynamic")),
                makeASTFunction("if", is_array(), dynamic->clone(), std::move(wrapped))),
            type("Array(Dynamic)"));
        /// Only an array of arrays of the values whose text keeps their types is converted through its
        /// text, see `makeIsArrayConvertedThroughText`: a date there would become a string.
        auto converted_through_text = makeIsArrayConvertedThroughText(dynamic, "Array(Array(");
        auto elements = makeASTFunction(
            "if",
            converted_through_text->clone(),
            makeArrayOfDynamicFromText(dynamic, converted_through_text),
            std::move(other_elements));
        const std::string parameter = "__mongo_canonical_value_" + std::to_string(with_value_depth);
        auto canonical = makeASTFunction(
            "arrayMap", makeLambda(parameter, makeCanonicalDynamicElement(make_intrusive<ASTIdentifier>(parameter))), std::move(elements));
        auto result = withValue(std::move(canonical), [&](const ASTPtr & canonical_elements)
        {
            return makeASTFunction(
                "if",
                is_array(),
                makeASTFunction("CAST", canonical_elements->clone(), type("Dynamic")),
                makeASTFunction("arrayElement", canonical_elements->clone(), makeLiteral(Field(UInt64(1)))));
        });
        /// Any other array of arrays is compared as it is, see `makeIsArrayConvertedThroughText`.
        return makeASTFunction(
            "if",
            makeASTFunction("and", is_array_of_arrays->clone(), makeASTFunction("not", std::move(converted_through_text))),
            dynamic->clone(),
            std::move(result));
    });
}

/** `value` with its numbers in the form of `makeCanonicalDynamicValue` when it is a `Dynamic` or an
  * array of `Dynamic` elements, and as it is otherwise. The type stays the same.
  */
ASTPtr makeValueWithCanonicalNumber(const ASTPtr & value)
{
    return withValue(value, [](const ASTPtr & bound)
    {
        auto canonical = makeASTFunction("CAST", makeCanonicalDynamicValue(bound), makeASTFunction("toTypeName", bound->clone()));
        return makeASTFunction("if", makeHasDynamic(bound), std::move(canonical), bound->clone());
    });
}

/// Whether `value` is an array of `Dynamic` elements, which a wire insert infers for an array that
/// starts with a `null`. A constant.
ASTPtr makeIsArrayOfDynamic(const ASTPtr & value)
{
    return makeASTFunction(
        "match", makeASTFunction("toTypeName", value->clone()), makeLiteral(Field(String(R"(^Array\(Dynamic(\(.*\))?\)$)"))));
}

/** `array` with its numbers in the form of `makeCanonicalDynamicNumber` when it is an array of
  * `Dynamic` elements, and as it is otherwise. The type stays the same.
  */
ASTPtr makeArrayWithCanonicalNumbers(const ASTPtr & array)
{
    return withValue(array, [](const ASTPtr & value)
    {
        auto element = make_intrusive<ASTIdentifier>("__mongo_canonical_element");
        auto canonical = makeASTFunction(
            "CAST",
            makeASTFunction("arrayMap", makeLambda("__mongo_canonical_element", makeCanonicalDynamicNumber(element)), value->clone()),
            makeASTFunction("toTypeName", value->clone()));
        return makeASTFunction("if", makeIsArrayOfDynamic(value), std::move(canonical), value->clone());
    });
}

/** `function` - `has` or `indexOf` - of `array` and `element`, comparing numbers by value as Mongo
  * does when either holds a `Dynamic`, see `makeCanonicalDynamicNumber`: then both are converted to
  * `Dynamic` with their numbers in one form. Otherwise it is `function` of them as they are, which
  * converts its arguments to a common type.
  */
ASTPtr makeMongoArraySearch(const char * function, const ASTPtr & array, const ASTPtr & element)
{
    return withValue(array, [&](const ASTPtr & haystack)
    {
        return withValue(element, [&](const ASTPtr & needle)
        {
            auto any_dynamic = makeASTFunction(
                "or",
                makeASTFunction(
                    "match",
                    makeASTFunction("toTypeName", haystack->clone()),
                    makeLiteral(Field(String(R"(^Array\(Dynamic)")))),
                makeIsDynamic(needle));
            auto canonical_element = make_intrusive<ASTIdentifier>("__mongo_canonical_element");
            auto canonical_haystack = makeASTFunction(
                "arrayMap",
                makeLambda("__mongo_canonical_element", makeCanonicalDynamicNumber(canonical_element)),
                haystack->clone());
            return makeASTFunction(
                "if",
                std::move(any_dynamic),
                makeASTFunction(function, std::move(canonical_haystack), makeCanonicalDynamicNumber(needle)),
                makeASTFunction(function, haystack->clone(), needle->clone()));
        });
    });
}

ASTPtr makeMongoHas(const ASTPtr & array, const ASTPtr & element)
{
    return makeMongoArraySearch("has", array, element);
}

/** Whether `value` is a date in each row: by the type of its value for a `Dynamic`, see
  * `makeRuntimeTypeName`, and the same constant as `makeIsDate` for any other type.
  */
ASTPtr makeIsRuntimeDate(const ASTPtr & value)
{
    return makeASTFunction(
        "match", makeRuntimeTypeName(value), makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*(Date|DateTime))"))));
}

/** Whether `value` is a `Dynamic` or a `Variant` that holds a date in the row, see
  * `makeHasRuntimeType`. `false` for any other type, whose dates are told by `makeIsDate` when the
  * query is analyzed.
  */
ASTPtr makeIsDynamicHoldingDate(const ASTPtr & value)
{
    return makeASTFunction("and", makeHasRuntimeType(value), makeIsRuntimeDate(value));
}

/** Whether `value` is a `Dynamic` or a `Variant` that holds a decimal in the row, see
  * `makeHasRuntimeType`. `false` for any other type, whose decimals are told by the constant
  * `toTypeName`.
  */
ASTPtr makeIsDynamicHoldingDecimal(const ASTPtr & value)
{
    return makeASTFunction(
        "and",
        makeHasRuntimeType(value),
        makeASTFunction("match", makeRuntimeTypeName(value), makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*Decimal)")))));
}

/** `value` as a `DateTime64(3, 'UTC')`, or the epoch when it is not a date. It never throws, so it can
  * be the branch of a dispatch on `makeIsRuntimeDate` that is evaluated for the values that are not
  * dates too: with the old analyzer and `short_circuit_function_evaluation = 'disable'`, or for the
  * rows of a `Dynamic` that hold a value of another type.
  */
ASTPtr makeDateOrEpoch(const ASTPtr & value)
{
    return makeASTFunction(
        "ifNull",
        makeASTFunction("accurateCastOrNull", value->clone(), makeLiteral(Field(String("DateTime64(3, 'UTC')")))),
        makeASTFunction("toDateTime64", makeLiteral(Field(UInt64(0))), makeLiteral(Field(UInt64(3))), makeLiteral(Field(String("UTC")))));
}

/// `value`, which throws when the query is analyzed if `condition` - a constant - is true.
ASTPtr withGuard(ASTPtr value, ASTPtr condition, const std::string & message)
{
    auto guard = makeASTFunction("throwIf", std::move(condition), makeLiteral(Field(message)));
    return makeASTFunction("tupleElement", makeASTFunction("tuple", std::move(value), std::move(guard)), makeLiteral(Field(UInt64(1))));
}

/** `exact`, which throws when it is evaluated if it is a 64-bit integer that wrapped around. Mongo
  * promotes an integer result that does not fit a 64-bit integer to a double, while ClickHouse
  * wraps it around, and changes its sign, e.g. `9223372036854775807 + 1` is `-9223372036854775808`.
  * A result of one type or another is not something a query can have, so such a result is an
  * error instead. `approximate` is the same computation in `Float64`: a result that did not wrap
  * around differs from it by the rounding of a few operations, while one that did by a multiple of
  * `2^64`, so the two are told apart by a margin of `2^62`.
  *
  * ClickHouse does not check the multiplication of 128 and 256-bit integers and decimals either,
  * and does not check the addition of 128 and 256-bit integers, e.g. a `Decimal128` of `9e37`
  * times `2` is negative. When `magnitude` is given - the same computation as `approximate` over
  * the absolute values of the operands - a result of such a type is checked as well. Its scale is
  * the one of its type, so the margin is relative to `magnitude` instead: at most `1000` operands
  * (`max_folded_operands`) round a result by less than `2^-42` of it, while a result that wrapped
  * around differs by at least `2 / 1000` of it, as each operand fits the type. The same holds for
  * `$sum` over the rows of a group, with `magnitude` the sum of their absolute values: it is rounded
  * by less than `2^-30` of it for millions of rows even in the worst case, and a sum that wrapped
  * around differs by more than that for fewer than `2^30` rows. A result of any other type - a
  * float, a smaller integer - is not checked, the condition folds away.
  */
ASTPtr withIntegerOverflowCheck(const ASTPtr & exact, ASTPtr approximate, ASTPtr magnitude = nullptr)
{
    /// The type of a `Dynamic` result is the one of its value in each row, see `makeRuntimeTypeName`.
    auto is_wide_integer = makeASTFunction(
        "match",
        makeRuntimeTypeName(exact),
        makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*U?Int64\)*$)"))));
    auto deviation = makeASTFunction(
        "abs", makeASTFunction("minus", makeASTFunction("toFloat64", exact->clone()), approximate->clone()));
    auto overflow = makeASTFunction(
        "ifNull",
        makeASTFunction(
            "and",
            std::move(is_wide_integer),
            makeASTFunction("greater", deviation->clone(), makeLiteral(Field(UInt64(1) << 62)))),
        makeLiteral(Field(false)));
    auto guards = makeASTFunction(
        "tuple",
        exact->clone(),
        makeASTFunction(
            "throwIf", std::move(overflow), makeLiteral(Field(String("The result of an integer arithmetic does not fit a 64-bit integer")))));
    if (magnitude)
    {
        auto is_unchecked = makeASTFunction(
            "match",
            makeRuntimeTypeName(exact),
            makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*(U?Int(128|256)|Decimal)\b)"))));
        /// A result of at most `76` digits is finite, so an infinite approximation is an overflow too.
        auto wrapped = makeASTFunction(
            "or",
            makeASTFunction(
                "greater",
                std::move(deviation),
                makeASTFunction("multiply", std::move(magnitude), makeLiteral(Field(Float64(1.0 / static_cast<double>(UInt64(1) << 30)))))),
            makeASTFunction("isInfinite", std::move(approximate)));
        guards->arguments->children.push_back(makeASTFunction(
            "throwIf",
            makeASTFunction(
                "ifNull", makeASTFunction("and", std::move(is_unchecked), std::move(wrapped)), makeLiteral(Field(false))),
            makeLiteral(Field(String("The result of an arithmetic does not fit its type")))));
    }
    return makeASTFunction("tupleElement", std::move(guards), makeLiteral(Field(UInt64(1))));
}

/// `body` applied to the values of all of `values`, each bound once, see `withValue`.
ASTPtr withValues(
    const ASTs & values,
    const std::function<ASTPtr(const ASTs &)> & body,
    ASTs bound = {})
{
    if (bound.size() == values.size())
        return body(bound);
    return withValue(values[bound.size()], [&](const ASTPtr & value)
    {
        auto next = bound;
        next.push_back(value);
        return withValues(values, body, std::move(next));
    });
}

/** The concatenation of `arrays`, which keeps their booleans next to numbers. `arrayConcat` converts
  * the elements of its arguments to their common type, so `[true]` and `[2]` become `[true, true]`,
  * while Mongo keeps the elements as they are. So when the arrays differ in the categories of their
  * elements (see `makeMongoTypeCategory`), and one of them holds a boolean, each element is converted
  * to `Dynamic` before the concatenation, by a choice that the query folds when it is analyzed. The
  * category of an array of strings, of the empty array or of a `NULL` is empty, and an array with a
  * `Dynamic` keeps the booleans anyway. An argument that is not an array - a `NULL`, a `Dynamic` - is
  * replaced by the empty array in the converted form, which is not chosen for it.
  */
ASTPtr makeMongoArrayConcat(ASTs arrays)
{
    if (arrays.size() < 2)
        return makeFunction("arrayConcat", std::move(arrays));
    return withValues(arrays, [](const ASTs & values)
    {
        auto categories = makeASTFunction("array");
        auto converted = makeASTFunction("arrayConcat");
        for (const auto & value : values)
        {
            categories->arguments->children.push_back(makeMongoTypeCategory(makeASTFunction("toTypeName", value->clone())));
            auto is_array
                = makeASTFunction("startsWith", makeASTFunction("toTypeName", value->clone()), makeLiteral(Field(String("Array("))));
            auto array = makeASTFunction(
                "tupleElement",
                makeASTFunction("tuple", value->clone(), makeASTFunction("array")),
                makeASTFunction("if", std::move(is_array), makeLiteral(Field(UInt64(1))), makeLiteral(Field(UInt64(2)))));
            const std::string parameter = "__mongo_concatenated_element";
            converted->arguments->children.push_back(makeASTFunction(
                "arrayMap",
                makeLambda(
                    parameter,
                    makeASTFunction("CAST", make_intrusive<ASTIdentifier>(parameter), makeLiteral(Field(String("Dynamic"))))),
                std::move(array)));
        }
        /// The distinct categories joined by `|`: at most one of them is empty, so two of them are
        /// not empty when a `|` has something on both sides.
        auto joined = makeASTFunction(
            "arrayStringConcat", makeASTFunction("arrayDistinct", std::move(categories)), makeLiteral(Field(String("|"))));
        auto converts_boolean = makeASTFunction(
            "and",
            makeASTFunction("match", joined->clone(), makeLiteral(Field(String("^[^D]*Bool[^D]*$")))),
            makeASTFunction("match", joined->clone(), makeLiteral(Field(String("[^|][|]+[^|]")))));
        ASTs plain(values.begin(), values.end());
        for (auto & value : plain)
            value = value->clone();
        return makeASTFunction(
            "tupleElement",
            makeASTFunction("tuple", std::move(converted), makeFunction("arrayConcat", std::move(plain))),
            makeASTFunction("if", std::move(converts_boolean), makeLiteral(Field(UInt64(1))), makeLiteral(Field(UInt64(2)))));
    });
}

/// The milliseconds since the epoch of a date.
ASTPtr makeEpochMilliseconds(const ASTPtr & date)
{
    return makeASTFunction(
        "toUnixTimestamp64Milli", makeASTFunction("toDateTime64", date->clone(), makeLiteral(Field(UInt64(3))), makeLiteral(Field(String("UTC")))));
}

/** The arithmetic of `$add` and `$subtract` on a date counts milliseconds in Mongo, and the
  * difference of two dates is a number of milliseconds, while ClickHouse adds a number to a date as
  * seconds. The types are only known when the query is analyzed, and the lowering of a date and of
  * a number would have different types, so a date operand is rejected there.
  */
constexpr auto date_arithmetic_message
    = "Date arithmetic in '$add' and '$subtract' is not supported: use '$dateAdd', '$dateSubtract' or '$dateDiff'";

/// The interval a date unit of `$dateAdd` and `$dateSubtract` adds up.
std::string dateIntervalFunction(const rapidjson::Value & unit, std::string_view operator_name)
{
    if (!unit.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'unit' of '{}' must be a string", operator_name);

    static const UnorderedMapWithMemoryTracking<std::string_view, std::string> intervals = {
        {"year", "toIntervalYear"},
        {"quarter", "toIntervalQuarter"},
        {"month", "toIntervalMonth"},
        {"week", "toIntervalWeek"},
        {"day", "toIntervalDay"},
        {"hour", "toIntervalHour"},
        {"minute", "toIntervalMinute"},
        {"second", "toIntervalSecond"},
        {"millisecond", "toIntervalMillisecond"},
    };

    auto it = intervals.find(stringView(unit));
    if (it == intervals.end())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The unit '{}' of '{}' is not supported", stringView(unit), operator_name);
    return it->second;
}

/** The regular expression of `$regexFind` and `$regexMatch`: the `regex` field - a bare pattern
  * string, or the Extended JSON document a driver sends for a regular expression literal - with
  * the sibling `options` field of the operator applied to it. Mongo rejects `options` next to a
  * regular expression that carries options of its own, and so does this.
  */
std::string parseRegularExpressionField(const rapidjson::Value & argument, std::string_view operator_name)
{
    const auto & value = requireMember(argument, "regex", operator_name);

    std::string_view options;
    if (auto it = argument.FindMember("options"); it != argument.MemberEnd())
    {
        if (!it->value.IsString())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'options' of '{}' must be a string", operator_name);
        options = stringView(it->value);
        if (!value.IsString())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The 'options' of '{}' cannot be set next to a regular expression that carries options of its own",
                operator_name);
    }

    if (value.IsString())
        return applyMongoRegularExpressionOptions(stringView(value), options);
    if (auto pattern = tryParseMongoRegularExpression(value))
        return *pattern;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'regex' of '{}' must be a string or a regular expression", operator_name);
}

/** The lowering of `$toDecimal`, which is supposed to preserve the full value: Mongo's
  * `Decimal128` carries an exponent of its own, so no single fixed scale can hold every value,
  * and the scale has to be derived from the argument the way `$numberDecimal` derives it.
  * A constant carries its digits, so its exact scale is computed here; a value that fits no
  * scale of `Decimal128` is rejected rather than silently rounded. A non-constant argument
  * only converts exactly when it is an integer or a boolean - their scale is zero whatever
  * the value - so anything else is rejected when the query is analyzed, by a `throwIf` on the
  * type name, which is a constant.
  */
ASTPtr makeToDecimal(ASTPtr argument)
{
    if (const auto * literal = argument->as<ASTLiteral>())
    {
        std::optional<UInt32> scale;
        switch (literal->value.getType())
        {
            case Field::Types::Null:
            case Field::Types::Bool:
            case Field::Types::Int64:
            case Field::Types::UInt64:
                scale = 0;
                break;
            case Field::Types::String:
                scale = decimalScaleOfNumberDecimal(literal->value.safeGet<String>());
                break;
            case Field::Types::Float64:
            {
                /// The shortest decimal text that reads back as the same double, which is what
                /// Mongo preserves when it converts a double to a decimal. The text is what gets
                /// converted, not the double: `toDecimal128(1.15, 2)` multiplies in floating
                /// point and truncates to `1.14`, while the text `1.15` is parsed exactly.
                String text = applyVisitor(FieldVisitorToString(), literal->value);
                scale = decimalScaleOfNumberDecimal(text);
                argument = makeLiteral(Field(std::move(text)));
                break;
            }
            default:
                break;
        }
        if (!scale)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The argument of '$toDecimal' cannot be represented exactly by a Decimal128");
        return makeASTFunction("toDecimal128", std::move(argument), makeLiteral(Field(UInt64(*scale))));
    }

    /// The `CAST` a `$numberDecimal` wrapper lowers into already carries the exact scale of its
    /// value (see `tryParseMongoConstant`), so it is a decimal already.
    if (const auto * function = argument->as<ASTFunction>(); function && function->name == "CAST")
        return argument;

    /// The argument is used twice, so it is bound once (see `withValue`).
    return withValue(std::move(argument), [](const ASTPtr & value)
    {
        /// The wrappers `Nullable` and `LowCardinality` do not change the value space, so a wrapped
        /// integer or boolean converts exactly at scale 0 as well.
        auto is_exact = makeASTFunction(
            "match",
            makeASTFunction("toTypeName", value->clone()),
            makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*(U?Int(8|16|32|64|128|256)|Bool)\)*$)"))));
        auto guard = makeASTFunction(
            "throwIf",
            makeASTFunction("not", std::move(is_exact)),
            makeLiteral(Field(String(
                "'$toDecimal' of a non-constant value is only exact for an integer or a boolean; "
                "spell any other value as a '$numberDecimal' or a string literal, which carry their scale"))));
        return makeASTFunction("plus", makeASTFunction("toDecimal128", value->clone(), makeLiteral(Field(UInt64(0)))), std::move(guard));
    });
}

/** A comparison of Mongo, which is always a boolean: `null` equals `null` and is less than any
  * other value, as in the BSON order, while a SQL comparison is `NULL` when an operand is. `$eq`
  * and `$ne` are the null-safe `isNotDistinctFrom` and `isDistinctFrom`. An ordering comparison
  * is `NULL` exactly when an operand is, and then its result depends only on which of them is:
  * `a < b` holds when `b` is not null (then `a` is), `a <= b` when `a` is null, and so on.
  */
ASTPtr makeComparison(std::string_view name, ASTPtr left, ASTPtr right)
{
    if (name == "$eq" || name == "$ne")
    {
        /** A `Dynamic` compares values of different types by the names of the types, so the
          * `Int64` `7` a wire insert stores in a field that starts with `null` would differ from the
          * `UInt8` `7` of a literal, also as an element of an array. When either operand is a
          * `Dynamic` or an array of them, both are compared with their numbers in one form, see
          * `makeCanonicalDynamicValue`, as `$in` does.
          */
        const char * function = name == "$eq" ? "isNotDistinctFrom" : "isDistinctFrom";
        return withValue(std::move(left), [&](const ASTPtr & lhs)
        {
            return withValue(right, [&](const ASTPtr & rhs)
            {
                return makeASTFunction(
                    "if",
                    makeASTFunction("or", makeHasDynamic(lhs), makeHasDynamic(rhs)),
                    makeASTFunction(function, makeCanonicalDynamicValue(lhs), makeCanonicalDynamicValue(rhs)),
                    makeASTFunction(function, lhs->clone(), rhs->clone()));
            });
        });
    }

    /// The comparison, and which operand decides the result when one of them is null and whether
    /// that result is that the operand is null or is not.
    std::string function;
    bool decided_by_left = false;
    bool decided_by_null = false;
    if (name == "$lt")
    {
        function = "less";
    }
    else if (name == "$lte")
    {
        function = "lessOrEquals";
        decided_by_left = true;
        decided_by_null = true;
    }
    else if (name == "$gt")
    {
        function = "greater";
        decided_by_left = true;
    }
    else if (name == "$gte")
    {
        function = "greaterOrEquals";
        decided_by_null = true;
    }
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected comparison '{}'", name);

    /// The deciding operand is used twice, so it is bound once (see `withValue`).
    ASTPtr & deciding = decided_by_left ? left : right;
    ASTPtr other = decided_by_left ? std::move(right) : std::move(left);
    return withValue(std::move(deciding), [&](const ASTPtr & value)
    {
        auto comparison = decided_by_left ? makeASTFunction(function, value->clone(), other) : makeASTFunction(function, other, value->clone());
        return makeASTFunction("ifNull", std::move(comparison), makeASTFunction(decided_by_null ? "isNull" : "isNotNull", value->clone()));
    });
}

/** The lowering of `$toDate`. Mongo reads a numeric argument as Unix *milliseconds*, while
  * `toDateTime64` reads a number as seconds - `{"$toDate": 1546300800000}` is 2019 in Mongo,
  * not the year 2282 - so a numeric argument goes through `fromUnixTimestamp64Milli` instead.
  * A literal carries its type here; any other argument dispatches on `toTypeName`, which the
  * analyzer folds into a constant, so exactly one of the branches survives the analysis - except
  * for a `Dynamic`, which dispatches on the type of its value in each row.
  * Mongo does not convert a boolean to a date, so a boolean is rejected - also a computed one, which
  * the caller translates to a `Bool`, see `parseArgumentsMarkingBoolean`.
  */
ASTPtr makeToDate(ASTPtr argument)
{
    static constexpr auto bool_message = "Unsupported conversion from bool to date in '$toDate'";

    const auto parsed = [](ASTPtr arg)
    {
        return makeASTFunction("toDateTime64", std::move(arg), makeLiteral(Field(UInt64(3))), makeLiteral(Field(String("UTC"))));
    };

    if (const auto * literal = argument->as<ASTLiteral>())
    {
        switch (literal->value.getType())
        {
            case Field::Types::Int64:
            case Field::Types::UInt64:
            case Field::Types::Float64:
                /// A fractional count of milliseconds truncates, as a BSON double does.
                return makeASTFunction(
                    "fromUnixTimestamp64Milli", makeASTFunction("toInt64", std::move(argument)), makeLiteral(Field(String("UTC"))));
            case Field::Types::Bool:
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported conversion from bool to date in '$toDate'");
            default:
                return parsed(std::move(argument));
        }
    }

    /// The argument is used by every branch, so it is bound once (see `withValue`).
    return withValue(std::move(argument), [&parsed](const ASTPtr & value)
    {
        /// Neither branch may throw for the type of the other: the losing branch is dropped by the
        /// analyzer and skipped by short-circuit evaluation, but with the old analyzer and
        /// `short_circuit_function_evaluation = 'disable'` it still runs. `toFloat64OrZero` over
        /// `toString` reads any type without throwing; the string it produces for a number is the
        /// number itself, and the branch taken for a string never uses it.
        ///
        /// Mongo truncates the number itself, while a conversion through `Float64` rounds first: a
        /// decimal `1500.99999999999999999` would become `1501`. So a number written in positional
        /// notation - every integer and decimal, and a float that is not too large or too small -
        /// is truncated exactly by taking the digits before its point. Only a float printed in the
        /// exponent notation goes through `Float64`, which it is already.
        auto text = makeASTFunction("toString", value->clone());
        auto truncated = makeASTFunction(
            "if",
            makeASTFunction("match", text, makeLiteral(Field(String(R"(^-?[0-9]+(\.[0-9]*)?$)")))),
            makeASTFunction("toInt64OrZero", makeASTFunction("extract", text->clone(), makeLiteral(Field(String(R"(^-?[0-9]+)"))))),
            makeASTFunction("toInt64", makeASTFunction("toFloat64OrZero", text->clone())));
        auto milliseconds = makeASTFunction("fromUnixTimestamp64Milli", std::move(truncated), makeLiteral(Field(String("UTC"))));
        /// `Nullable` and `LowCardinality` wrappers of a numeric type are numeric as well - the type
        /// name of an ordinary column such as `Nullable(Int64)` must not fall through to the branch
        /// that reads a number as seconds. A `Dynamic` - a field whose first value was `null` -
        /// holds a number in one document and a string in another, so its type is the one of the
        /// value in each row, see `makeRuntimeTypeName`; for any other type it is a constant.
        auto is_a_number = makeASTFunction(
            "match",
            makeRuntimeTypeName(value),
            makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*(U?Int|B?Float|Decimal))"))));
        ASTPtr converted = makeASTFunction("if", std::move(is_a_number), std::move(milliseconds), parsed(value->clone()));
        /// A boolean - a `Bool` column, a computed boolean, or a `Dynamic` holding one in the row.
        auto is_a_boolean = makeASTFunction(
            "match", makeRuntimeTypeName(value), makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*Bool)"))));
        converted = withGuard(std::move(converted), std::move(is_a_boolean), bool_message);
        /// A conversion of a `Dynamic` is not `Nullable`, and converts a `null` to the epoch, while
        /// `$toDate` of a `null` is `null`. For any other type the condition is true exactly when
        /// the conversion is `NULL`, and a constant `false` for a type that is not `Nullable`.
        return makeASTFunction("if", makeASTFunction("isNull", value->clone()), makeNull(), std::move(converted));
    });
}

/** `converted` for a `NULL` `value` is `NULL`, as the conversion operators of Mongo return. A
  * conversion of a `Dynamic` is not `Nullable`, and turns its `NULL` into the default value of the
  * type it converts to, such as `0` or an empty string, whatever `cast_keep_nullable` is. For a type
  * that is not `Nullable` the condition is a constant `false`.
  */
ASTPtr withNullPreserved(const ASTPtr & value, ASTPtr converted)
{
    return makeASTFunction("if", makeASTFunction("isNull", value->clone()), makeNull(), std::move(converted));
}

/** The lowering of `$toInt`. `toInt32` wraps a value outside the range of a 32-bit integer around,
  * while Mongo rejects it, so the truncated value is checked first; the fraction of a value in the
  * range is truncated by both. The truncation is done exactly by `toInt128`, as in `makeToLong`: a
  * check through `Float64` would round a decimal such as `2147483647.999999999999999` up to
  * `2147483648`, out of the range, although its truncation is in it. `toInt128` rejects a `NaN` and
  * wraps a value far out of its own range, so a rough check through `Float64` comes first and
  * bounds the magnitude. A `NULL` passes the check and converts to `NULL`, as it does in Mongo.
  */
ASTPtr makeToInt(ASTPtr argument)
{
    return withValue(std::move(argument), [](const ASTPtr & value)
    {
        auto bounded = makeASTFunction(
            "less", makeASTFunction("abs", makeASTFunction("toFloat64", value->clone())), makeLiteral(Field(Float64(1e19))));
        auto truncated = makeASTFunction("toInt128", value->clone());
        auto in_range = makeASTFunction(
            "and",
            makeASTFunction("greaterOrEquals", truncated, makeLiteral(Field(Int64(std::numeric_limits<Int32>::min())))),
            makeASTFunction("lessOrEquals", truncated->clone(), makeLiteral(Field(Int64(std::numeric_limits<Int32>::max())))));
        auto out_of_range = makeASTFunction(
            "and",
            makeASTFunction("isNotNull", value->clone()),
            makeASTFunction("not", makeASTFunction("if", std::move(bounded), std::move(in_range), makeLiteral(Field(UInt64(0))))));
        auto guard = makeASTFunction(
            "throwIf",
            std::move(out_of_range),
            makeLiteral(Field(String("The value of '$toInt' is out of the range of a 32-bit integer"))));
        /// Unlike `$toLong` and `$toDouble`, Mongo's `$toInt` does not convert a date, so a date is
        /// an error rather than a number of seconds. The check folds for a type that is not
        /// `Dynamic`; for a `Dynamic` it is done in every row, see `makeIsRuntimeDate`. It is the
        /// outer condition, so that a date is reported as a date rather than as out of the range.
        auto date_guard = makeASTFunction(
            "throwIf",
            makeASTFunction("and", makeASTFunction("isNotNull", value->clone()), makeIsRuntimeDate(value)),
            makeLiteral(Field(String("'$toInt' does not convert a date"))));
        /// The conditions are never true: they throw instead.
        return withNullPreserved(
            value,
            makeASTFunction(
                "if",
                std::move(date_guard),
                makeASTFunction("toInt32", makeLiteral(Field(UInt64(0)))),
                makeASTFunction(
                    "if",
                    std::move(guard),
                    makeASTFunction("toInt32", makeLiteral(Field(UInt64(0)))),
                    makeASTFunction("toInt32", value->clone()))));
    });
}

/** The lowering of `$toLong`. A date converts to its milliseconds since the epoch. Any other value
  * converts as `toInt64` does, which wraps a value outside the range of a 64-bit integer around,
  * while Mongo rejects it, so the truncated value is checked first. The truncation is done exactly
  * by `toInt128`: a check through `Float64` would round a decimal such as `9007199254740991.9`
  * independently of its truncation. `toInt128` rejects a `NaN` and wraps a value far out of its
  * own range, so a rough check through `Float64` comes first and bounds the magnitude.
  */
ASTPtr makeToLong(ASTPtr argument)
{
    const auto * literal = argument->as<ASTLiteral>();
    /// `$toLong` of `null` is `null`.
    if (literal && literal->value.isNull())
        return makeNull();
    const bool is_literal = literal != nullptr;
    return withValue(std::move(argument), [is_literal](const ASTPtr & value) -> ASTPtr
    {
        auto bounded = makeASTFunction(
            "less", makeASTFunction("abs", makeASTFunction("toFloat64", value->clone())), makeLiteral(Field(Float64(1e19))));
        auto truncated = makeASTFunction("toInt128", value->clone());
        auto in_range = makeASTFunction(
            "and",
            makeASTFunction("greaterOrEquals", truncated, makeLiteral(Field(std::numeric_limits<Int64>::min()))),
            makeASTFunction("lessOrEquals", truncated->clone(), makeLiteral(Field(std::numeric_limits<Int64>::max()))));
        /// A `NULL` passes the check and converts to `NULL`, as in `makeToInt`.
        auto out_of_range = makeASTFunction(
            "and",
            makeASTFunction("isNotNull", value->clone()),
            makeASTFunction("not", makeASTFunction("if", std::move(bounded), std::move(in_range), makeLiteral(Field(UInt64(0))))));
        auto guard = makeASTFunction(
            "throwIf",
            std::move(out_of_range),
            makeLiteral(Field(String("The value of '$toLong' is out of the range of a 64-bit integer"))));
        /// The condition is never true: it throws instead.
        auto checked = makeASTFunction(
            "if", std::move(guard), makeASTFunction("toInt64", makeLiteral(Field(UInt64(0)))), makeASTFunction("toInt64", value->clone()));
        if (is_literal)
            return checked;
        /// A date held by a `Dynamic` is a date too, see `makeIsRuntimeDate`.
        return withNullPreserved(
            value, makeASTFunction("if", makeIsRuntimeDate(value), makeEpochMilliseconds(makeDateOrEpoch(value)), std::move(checked)));
    });
}

/// The lowering of `$toDouble`, where a date converts to its milliseconds since the epoch.
ASTPtr makeToDouble(ASTPtr argument)
{
    if (argument->as<ASTLiteral>())
        return makeASTFunction("toFloat64", std::move(argument));
    return withValue(std::move(argument), [](const ASTPtr & value)
    {
        /// A date held by a `Dynamic` is a date too, see `makeIsRuntimeDate`.
        return withNullPreserved(
            value,
            makeASTFunction(
                "if",
                makeIsRuntimeDate(value),
                makeASTFunction("toFloat64", makeEpochMilliseconds(makeDateOrEpoch(value))),
                makeASTFunction("toFloat64", value->clone())));
    });
}

/** The truth value of a document value in Mongo, which `$toBool` converts to: a number is true
  * unless it is zero, and every other value - a string, including `"false"` and `""`, a date, an
  * array - is true. `toBool` would parse a string instead. A number is read through its text,
  * which is the same for every numeric type and never throws; a boolean prints as `true` or
  * `false`. A `NULL` stays `NULL`.
  */
ASTPtr makeToBool(ASTPtr argument)
{
    return withValue(std::move(argument), [](const ASTPtr & value)
    {
        /// The type of a `Dynamic` is the one of its value, see `makeRuntimeTypeName`.
        auto is_number = makeASTFunction(
            "match",
            makeRuntimeTypeName(value),
            makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*(U?Int|B?Float|Decimal|Bool))"))));
        auto text = makeASTFunction("toString", value->clone());
        auto number_truth = makeASTFunction(
            "toBool",
            makeASTFunction(
                "or",
                makeASTFunction("equals", text, makeLiteral(Field(String("true")))),
                makeASTFunction("notEquals", makeASTFunction("toFloat64OrZero", text->clone()), makeLiteral(Field(UInt64(0))))));
        auto other_truth = makeASTFunction(
            "if",
            makeASTFunction("isNull", value->clone()),
            makeASTFunction("CAST", makeNull(), makeLiteral(Field(String("Nullable(Bool)")))),
            makeLiteral(Field(true)));
        return makeASTFunction("if", std::move(is_number), std::move(number_truth), std::move(other_truth));
    });
}

/** The truth value of a condition in Mongo - of an argument of `$not`, `$and` and `$or`, of the
  * condition of `$cond`, `$switch` and `$filter`, of an element of `$anyElementTrue` and
  * `$allElementsTrue` - where `null` is false, see `makeToBool`.
  */
ASTPtr makeTruthValue(ASTPtr argument)
{
    return makeASTFunction("ifNull", makeToBool(std::move(argument)), makeLiteral(Field(false)));
}

/// The text of the `format` of a date operator, which has to be a constant string.
std::string_view requireDateFormat(const rapidjson::Value & format, std::string_view operator_name)
{
    if (!format.IsString())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only a constant string is supported as the 'format' of '{}'", operator_name);
    return stringView(format);
}

/** The lowering of `$dateToString`. Mongo's format specifiers differ from the ones of
  * `formatDateTime` - Mongo's `%M` is the minute, while `formatDateTime` prints the name of the
  * month for it - so the format is translated specifier by specifier. The specifiers that
  * `formatDateTime` has no counterpart for become expressions of their own, concatenated with the
  * formatted rest, and a specifier that cannot be translated is rejected rather than forwarded.
  */
ASTPtr makeDateToString(std::string_view format, const ASTPtr & value, const ASTPtr & timezone)
{
    /// Every part of the format reads the date, so it is bound once (see `withValue`).
    return withValue(value, [&](const ASTPtr & date)
    {
        ASTs parts;
        std::string pending_format;

        const auto with_timezone = [&](ASTPtr function)
        {
            if (timezone)
                function->as<ASTFunction &>().arguments->children.push_back(timezone->clone());
            return function;
        };
        const auto flush = [&]
        {
            if (pending_format.empty())
                return;
            parts.push_back(with_timezone(makeASTFunction("formatDateTime", date->clone(), makeLiteral(Field(pending_format)))));
            pending_format.clear();
        };
        const auto zero_padded = [](ASTPtr number, UInt64 width)
        {
            return makeASTFunction(
                "leftPad", makeASTFunction("toString", std::move(number)), makeLiteral(Field(width)), makeLiteral(Field(String("0"))));
        };

        for (size_t i = 0; i < format.size(); ++i)
        {
            if (format[i] != '%')
            {
                pending_format.push_back(format[i]);
                continue;
            }
            if (i + 1 == format.size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'format' of '$dateToString' must not end with a single '%'");

            ++i;
            const char specifier = format[i];
            switch (specifier)
            {
                /// The same in both languages.
                case 'b':
                case 'd':
                case 'G':
                case 'H':
                case 'j':
                case 'm':
                case 'S':
                case 'u':
                case 'V':
                case 'Y':
                case 'z':
                case '%':
                    pending_format.push_back('%');
                    pending_format.push_back(specifier);
                    break;
                /// The minute.
                case 'M':
                    pending_format.append("%i");
                    break;
                /// The milliseconds, `000` to `999`.
                case 'L':
                    flush();
                    parts.push_back(zero_padded(makeASTFunction("toMillisecond", date->clone()), 3));
                    break;
                /// The day of the week, from Sunday as 1 to Saturday as 7: the mode 3 of `toDayOfWeek`.
                case 'w':
                    flush();
                    parts.push_back(makeASTFunction(
                        "toString", with_timezone(makeASTFunction("toDayOfWeek", date->clone(), makeLiteral(Field(UInt64(3)))))));
                    break;
                /// The week of the year, `00` to `53`, where the week 1 starts on the first Sunday of the
                /// year: the mode 0 of `toWeek`.
                case 'U':
                    flush();
                    parts.push_back(zero_padded(with_timezone(makeASTFunction("toWeek", date->clone(), makeLiteral(Field(UInt64(0))))), 2));
                    break;
                default:
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The format specifier '%{}' of '$dateToString' is not supported", specifier);
            }
        }
        flush();

        if (parts.empty())
            return makeLiteral(Field(String()));
        if (parts.size() == 1)
            return parts.front();
        return makeFunction("concat", std::move(parts));
    });
}

/** The lowering of `$toString`. Mongo converts a date to its ISO 8601 text in UTC, with the
  * milliseconds and the `Z`, while `toString` prints the local time of the time zone of its type
  * without them. Which one the argument is is only known when the query is analyzed, so the date
  * branch is chosen by the type name, a constant. That branch must not throw for any other type:
  * `accurateCastOrNull` converts anything without throwing, and the `concat` with nothing of the
  * text of the argument keeps a `NULL` argument `NULL` while the result of an argument that is not
  * `Nullable` stays a `String`.
  */
ASTPtr makeToString(ASTPtr argument)
{
    if (argument->as<ASTLiteral>())
        return makeASTFunction("toString", std::move(argument));
    return withValue(std::move(argument), [](const ASTPtr & value)
    {
        auto as_date = makeDateOrEpoch(value);
        auto date_text = makeASTFunction(
            "concat",
            makeDateToString("%Y-%m-%dT%H:%M:%S.%LZ", as_date, makeLiteral(Field(String("UTC")))),
            makeASTFunction(
                "substring", makeASTFunction("toString", value->clone()), makeLiteral(Field(UInt64(1))), makeLiteral(Field(UInt64(0)))));
        /// A date held by a `Dynamic` is a date too, see `makeIsRuntimeDate`.
        return withNullPreserved(
            value, makeASTFunction("if", makeIsRuntimeDate(value), std::move(date_text), makeASTFunction("toString", value->clone())));
    });
}

/** The format of `$dateFromString` in the language of `parseDateTime`, see `makeDateToString`.
  * Only the specifiers that `parseDateTime` reads the same way are accepted.
  */
std::string translateDateFromStringFormat(std::string_view format)
{
    std::string result;
    for (size_t i = 0; i < format.size(); ++i)
    {
        if (format[i] != '%')
        {
            result.push_back(format[i]);
            continue;
        }
        if (i + 1 == format.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'format' of '$dateFromString' must not end with a single '%'");

        ++i;
        const char specifier = format[i];
        switch (specifier)
        {
            case 'b':
            case 'd':
            case 'H':
            case 'j':
            case 'm':
            case 'S':
            case 'Y':
            case 'z':
            case '%':
                result.push_back('%');
                result.push_back(specifier);
                break;
            case 'M':
                result.append("%i");
                break;
            default:
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The format specifier '%{}' of '$dateFromString' is not supported", specifier);
        }
    }
    return result;
}

/** The lowering of `$dateTrunc`. Only `date` and `unit` are translated; an option that changes the
  * result - a `binSize` other than 1, a `timezone`, a `startOfWeek` that is not the Monday that
  * `dateTrunc` starts a week on - is rejected rather than ignored. Mongo starts a week on Sunday
  * by default, so the unit `week` needs an explicit `startOfWeek` of Monday.
  */
ASTPtr makeDateTrunc(const rapidjson::Value & argument)
{
    constexpr std::string_view name = "$dateTrunc";
    auto date = parseMongoAggregateExpression(requireMember(argument, "date", name));
    const auto & unit = requireMember(argument, "unit", name);
    if (!unit.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'unit' of '$dateTrunc' must be a string");

    bool starts_week_on_monday = false;
    for (const auto & member : argument.GetObject())
    {
        const auto member_name = stringView(member.name);
        if (member_name == "date" || member_name == "unit")
            continue;
        if (member_name == "binSize")
        {
            if (!member.value.IsNumber() || member.value.GetDouble() != 1)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only a 'binSize' of 1 is supported in '$dateTrunc'");
        }
        else if (member_name == "startOfWeek")
        {
            if (!member.value.IsString())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'startOfWeek' of '$dateTrunc' must be a string");
            String day(stringView(member.value));
            std::transform(day.begin(), day.end(), day.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            if (day != "monday" && day != "mon")
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only a 'startOfWeek' of Monday is supported in '$dateTrunc'");
            starts_week_on_monday = true;
        }
        else if (member_name == "timezone")
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The 'timezone' of '$dateTrunc' is not supported");
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown argument '{}' of '$dateTrunc'", member_name);
    }

    if (stringView(unit) == "week" && !starts_week_on_monday)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The unit 'week' of '$dateTrunc' is only supported with a 'startOfWeek' of Monday: Mongo starts a week on Sunday by default");

    /// Mongo truncates in UTC, `dateTrunc` in the time zone of the type of the date.
    return makeASTFunction("dateTrunc", makeLiteral(Field(String(stringView(unit)))), std::move(date), makeLiteral(Field(String("UTC"))));
}

/** The `timezone` of a date operator. ClickHouse takes the time zone of a date function as a
  * constant only, and the translation of an operator may repeat its time zone - once per part of
  * the format of `$dateToString` - so it has to be a constant string here, which is cheap to copy.
  */
ASTPtr parseTimezoneValue(const rapidjson::Value & value, std::string_view operator_name)
{
    auto timezone = parseMongoAggregateExpression(value);
    const auto * literal = timezone->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::String)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only a constant string is supported as the 'timezone' of '{}'", operator_name);
    return timezone;
}

/// The `timezone` of a date operator, UTC by default. Members other than `allowed` and `timezone`
/// are rejected.
ASTPtr parseDateTimezone(const rapidjson::Value & argument, std::string_view operator_name, std::initializer_list<std::string_view> allowed)
{
    ASTPtr timezone;
    for (const auto & member : argument.GetObject())
    {
        const auto member_name = stringView(member.name);
        if (member_name == "timezone")
            timezone = parseTimezoneValue(member.value, operator_name);
        else if (std::find(allowed.begin(), allowed.end(), member_name) == allowed.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown argument '{}' of '{}'", member_name, operator_name);
    }
    if (!timezone)
        timezone = makeLiteral(Field(String("UTC")));
    return timezone;
}

/** The lowering of `$dateDiff`, which counts the boundaries of the unit between the dates in the
  * `timezone`, as `dateDiff` does. A week starts on `startOfWeek`, Sunday by default, while
  * `dateDiff` starts it on Monday: both dates are moved by the days from that day to the next
  * Monday, which turns the boundaries of the weeks into the ones `dateDiff` counts.
  */
ASTPtr makeDateDiff(const rapidjson::Value & argument)
{
    constexpr std::string_view name = "$dateDiff";
    const auto & unit_value = requireMember(argument, "unit", name);
    if (!unit_value.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'unit' of '$dateDiff' must be a string");
    const String unit(stringView(unit_value));
    static const UnorderedSetWithMemoryTracking<std::string_view> units
        = {"year", "quarter", "month", "week", "day", "hour", "minute", "second", "millisecond"};
    if (!units.contains(unit))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown unit '{}' of '$dateDiff'", unit);

    auto timezone = parseDateTimezone(argument, name, {"startDate", "endDate", "unit", "startOfWeek"});

    UInt64 days_to_monday = 1;
    if (auto it = argument.FindMember("startOfWeek"); it != argument.MemberEnd())
    {
        if (!it->value.IsString())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only a constant string is supported as the 'startOfWeek' of '$dateDiff'");
        String day(stringView(it->value));
        std::transform(day.begin(), day.end(), day.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        static const UnorderedMapWithMemoryTracking<std::string_view, UInt64> days = {
            {"monday", 0}, {"mon", 0}, {"tuesday", 6}, {"tue", 6}, {"wednesday", 5}, {"wed", 5}, {"thursday", 4}, {"thu", 4},
            {"friday", 3}, {"fri", 3}, {"saturday", 2}, {"sat", 2}, {"sunday", 1}, {"sun", 1}};
        auto day_it = days.find(day);
        if (day_it == days.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown 'startOfWeek' '{}' of '$dateDiff'", day);
        days_to_monday = day_it->second;
    }

    const auto zoned = [&](const char * member)
    {
        ASTPtr date = makeASTFunction(
            "toDateTime64", parseMongoAggregateExpression(requireMember(argument, member, name)), makeLiteral(Field(UInt64(3))), timezone->clone());
        if (unit == "week" && days_to_monday != 0)
            date = makeASTFunction("plus", std::move(date), makeASTFunction("toIntervalDay", makeLiteral(Field(days_to_monday))));
        return date;
    };
    return makeASTFunction("dateDiff", makeLiteral(Field(unit)), zoned("startDate"), zoned("endDate"), timezone->clone());
}

/** `value`, which throws when it is evaluated for a row in which `condition` holds. The condition
  * is evaluated for every row, also for a constant, so that a table without rows is no error.
  */
ASTPtr withRowGuard(ASTPtr value, ASTPtr condition, const std::string & message)
{
    auto guard = makeASTFunction(
        "throwIf",
        makeASTFunction("ifNull", makeASTFunction("materialize", std::move(condition)), makeLiteral(Field(false))),
        makeLiteral(Field(message)));
    return makeASTFunction("tupleElement", makeASTFunction("tuple", std::move(value), std::move(guard)), makeLiteral(Field(UInt64(1))));
}

/** `operand` of the arithmetic operator `name`, which throws when it is a boolean. Mongo accepts only
  * numbers - and dates for `$add` and `$subtract` - in arithmetic, while ClickHouse takes a `Bool`
  * for the `UInt8` `0` or `1`. A boolean literal is rejected right away. A field is rejected when
  * the query is analyzed when its type is `Bool`, and in each row where it is a `Dynamic` or a
  * `Variant` holding a `Bool`, see `withNumericCheck`. A field is cheap to refer to several times; any other operand is
  * kept as it is, so as not to copy it.
  */
ASTPtr withNumericOperand(ASTPtr operand, std::string_view name);

/** `operand`, which throws when it is a boolean: when the query is analyzed when its type is `Bool`,
  * and in each row where it is a `Dynamic` or a `Variant` holding a `Bool`, see `makeHasRuntimeType`.
  * `operand` is referred to several times, so it must be cheap to copy: a literal, a field, or the
  * parameter of `withValue`.
  */
ASTPtr withNumericCheck(const ASTPtr & operand, const String & message)
{
    auto is_boolean = makeASTFunction(
        "match", makeASTFunction("toTypeName", operand->clone()), makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*Bool\)*$)"))));
    auto holds_boolean = makeASTFunction(
        "and", makeHasRuntimeType(operand), makeASTFunction("equals", makeRuntimeTypeName(operand), makeLiteral(Field(String("Bool")))));
    return withRowGuard(withFoldedCheck(operand, std::move(is_boolean), message), std::move(holds_boolean), message);
}

ASTPtr withNumericOperand(ASTPtr operand, std::string_view name)
{
    const auto message = fmt::format("'{}' only supports numeric types, not a boolean", name);
    if (const auto * literal = operand->as<ASTLiteral>())
    {
        if (literal->value.getType() == Field::Types::Bool)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", message);
        return operand;
    }
    if (!operand->as<ASTIdentifier>())
        return operand;
    return withNumericCheck(operand, message);
}

/** Whether the aggregation expression `value` is an operator that always answers a boolean, such as
  * `{"$eq": [1, 1]}`. A ClickHouse comparison answers the `UInt8` `0` or `1`, which is not a `Bool`,
  * so its type does not tell it from a number, while the operator does.
  */
bool isMongoBooleanOperator(const rapidjson::Value & value)
{
    static const UnorderedSetWithMemoryTracking<std::string_view> boolean_operators
        = {"$eq", "$ne", "$lt", "$lte", "$gt", "$gte", "$and", "$or", "$not", "$in", "$regexMatch", "$anyElementTrue",
           "$allElementsTrue", "$toBool", "$isArray", "$isNumber", "$setEquals", "$setIsSubset"};
    return value.IsObject() && value.MemberCount() == 1 && boolean_operators.contains(stringView(value.MemberBegin()->name));
}

/** The results of the conditional operator `value` - the `then` and the `else` of a `$cond`, the
  * `then` of each branch and the `default` of a `$switch`, every argument of `$ifNull` - or nothing
  * when `value` is not one, or is malformed, which its translation reports.
  */
VectorWithMemoryTracking<const rapidjson::Value *> getMongoConditionalResults(const rapidjson::Value & value)
{
    VectorWithMemoryTracking<const rapidjson::Value *> results;
    if (!value.IsObject() || value.MemberCount() != 1)
        return results;
    const auto name = stringView(value.MemberBegin()->name);
    const auto & argument = value.MemberBegin()->value;
    if (name == "$cond")
    {
        if (argument.IsArray() && argument.Size() == 3)
        {
            results.push_back(&argument[1]);
            results.push_back(&argument[2]);
        }
        else if (argument.IsObject() && argument.HasMember("then") && argument.HasMember("else"))
        {
            results.push_back(&argument["then"]);
            results.push_back(&argument["else"]);
        }
    }
    else if (name == "$ifNull")
    {
        if (argument.IsArray())
        {
            for (const auto & operand : argument.GetArray())
                results.push_back(&operand);
        }
        else
            results.push_back(&argument);
    }
    else if (name == "$switch" && argument.IsObject())
    {
        auto branches = argument.FindMember("branches");
        if (branches == argument.MemberEnd() || !branches->value.IsArray())
            return results;
        for (const auto & branch : branches->value.GetArray())
        {
            if (!branch.IsObject() || !branch.HasMember("then"))
                return {};
            results.push_back(&branch["then"]);
        }
        if (auto default_it = argument.FindMember("default"); default_it != argument.MemberEnd())
            results.push_back(&default_it->value);
    }
    return results;
}

/** Whether the aggregation expression `value` always answers a boolean: a boolean literal, an
  * operator that answers one (see `isMongoBooleanOperator`), or a `$cond`, `$switch` or `$ifNull`
  * whose results all do. The translation of such a conditional is a `Bool`, see `parseMarkingBoolean`.
  */
bool isMongoBooleanExpression(const rapidjson::Value & value)
{
    if (value.IsBool() || isMongoBooleanOperator(value))
        return true;
    const auto results = getMongoConditionalResults(value);
    return !results.empty() && std::ranges::all_of(results, [](const auto * result) { return isMongoBooleanExpression(*result); });
}

/** Whether the aggregation expression `value` is an operator that never answers a boolean: one that
  * answers a number, a string, a date or an array whatever its operands are, such as `{"$add": [...]}`.
  */
bool isMongoNonBooleanOperator(const rapidjson::Value & value)
{
    static const UnorderedSetWithMemoryTracking<std::string_view> non_boolean_operators
        = {"$abs", "$add", "$ceil", "$concat", "$concatArrays", "$exp", "$floor", "$mod", "$multiply", "$range", "$reverseArray",
           "$round", "$strLenBytes", "$strLenCP", "$trunc", "$cmp", "$dateAdd", "$dateDiff", "$dateFromString", "$dateSubtract",
           "$dateToString", "$dateTrunc", "$divide", "$indexOfArray", "$indexOfBytes", "$indexOfCP", "$ln", "$log", "$log10",
           "$ltrim", "$rtrim", "$trim", "$pow", "$rand", "$replaceAll", "$replaceOne", "$setDifference", "$setIntersection",
           "$setUnion", "$size", "$split", "$sqrt", "$substr", "$substrBytes", "$substrCP", "$subtract", "$toDate", "$toDecimal",
           "$toDouble", "$toInt", "$toLong", "$toLower", "$toString", "$toUpper", "$map", "$filter", "$slice"};
    return value.IsObject() && value.MemberCount() == 1 && non_boolean_operators.contains(stringView(value.MemberBegin()->name));
}

/** Whether the aggregation expression `value` may answer a boolean, which is not known before the
  * query is analyzed, or before it is run: a boolean, an operator answering one, a field or a
  * variable, any other operator that may answer the value of a field - `$arrayElemAt` of an array of
  * booleans, say - and a conditional with such a result. A number, a string, a `null`, an array, an
  * Extended JSON constant other than a boolean, and an operator that never answers a boolean (see
  * `isMongoNonBooleanOperator`) do not.
  */
bool mayHoldMongoBoolean(const rapidjson::Value & value)
{
    if (value.IsBool())
        return true;
    if (value.IsString())
        return stringView(value).starts_with("$");
    if (!value.IsObject() || value.MemberCount() != 1 || !stringView(value.MemberBegin()->name).starts_with("$"))
        return false;
    if (auto constant = tryParseMongoConstant(value))
    {
        const auto * literal = constant->as<ASTLiteral>();
        return literal && literal->value.getType() == Field::Types::Bool;
    }
    const auto results = getMongoConditionalResults(value);
    if (!results.empty())
        return std::ranges::any_of(results, [](const auto * result) { return mayHoldMongoBoolean(*result); });
    return !isMongoNonBooleanOperator(value);
}

/** The translation of `value`, wrapped in `toBool` when it always answers a boolean that is not a
  * literal. A ClickHouse comparison answers the `UInt8` `0` or `1`: `toBool` makes it a `Bool`, and
  * marks it as a boolean, see `makeMongoArrayKeepingBooleans`.
  */
ASTPtr parseMarkingBoolean(const rapidjson::Value & value)
{
    auto result = parseMongoAggregateExpression(value);
    if (!value.IsBool() && isMongoBooleanExpression(value))
        return makeASTFunction("toBool", std::move(result));
    return result;
}

/** A result of a conditional nested as a result into an enclosing one, whose conversion to `Dynamic`
  * the outermost of them decides, see `makeMongoConditionalResults`: the condition under which it is
  * converted (`nullptr` for a result that is a conditional itself, whose own results are converted),
  * and its translation, made while the condition was built.
  */
struct MongoConditionalLeaf
{
    ASTPtr converts;
    ASTPtr translated;
};

/// The results of the conditionals being translated, see `makeMongoConditionalResults`, by their JSON.
thread_local UnorderedMapWithMemoryTracking<const rapidjson::Value *, MongoConditionalLeaf> mongo_conditional_leaves;

/** The results of the conditional whose results are `results`, and of the conditionals among them
  * at any depth, that are not conditionals themselves - the leaves - appended to `leaves`. Each of
  * `results` and of the nested results is appended to `all`.
  */
void collectMongoConditionalLeaves(
    const VectorWithMemoryTracking<const rapidjson::Value *> & results,
    VectorWithMemoryTracking<const rapidjson::Value *> & leaves,
    VectorWithMemoryTracking<const rapidjson::Value *> & all)
{
    for (const auto * result : results)
    {
        all.push_back(result);
        const auto nested = getMongoConditionalResults(*result);
        if (nested.empty())
            leaves.push_back(result);
        else
            collectMongoConditionalLeaves(nested, leaves, all);
    }
}

/// `value` converted to `Dynamic`, where an integer literal goes into it as an `Int64`, as a wire insert stores it.
ASTPtr makeMongoDynamicResult(const ASTPtr & value)
{
    ASTPtr result = value->clone();
    if (const auto * literal = value->as<ASTLiteral>())
    {
        const auto & field = literal->value;
        if (field.getType() == Field::Types::Int64
            || (field.getType() == Field::Types::UInt64 && field.safeGet<UInt64>() <= static_cast<UInt64>(std::numeric_limits<Int64>::max())))
            result = makeASTFunction("CAST", std::move(result), makeLiteral(Field(String("Int64"))));
    }
    return makeASTFunction("CAST", std::move(result), makeLiteral(Field(String("Dynamic"))));
}

/** The leaf `value` of a conditional, converted to `Dynamic` when `converts` holds - a constant -
  * and as it is otherwise, see `makeMongoConditionalResults`. A literal or a field is cheap to refer
  * to: it is taken by a constant index from a tuple of both forms, which the analyzer folds. Any other
  * expression is converted to the type `converts` chooses, so it is evaluated only once.
  */
/** The type name of the leaf `value` of a conditional, see `makeMongoConditionalResults`. An expression
  * other than a literal or a field is given an alias, unless it has one, and the type name refers to
  * the alias instead of copying the expression: the conditional refers to the type of each of its leaves
  * from each of them, and a copy would make a leaf with a conditional inside it - `$arrayElemAt` of an
  * array holding one, say - grow exponentially with the nesting. The alias is named by the hash of the
  * expression, so that identical leaves get identical definitions, which ClickHouse allows, and the
  * translation does not depend on what was translated before it.
  */
ASTPtr makeMongoConditionalLeafTypeName(const ASTPtr & value)
{
    if (value->as<ASTLiteral>() || value->as<ASTIdentifier>())
        return makeASTFunction("toTypeName", value->clone());
    auto alias = value->tryGetAlias();
    if (alias.empty())
    {
        const auto hash = value->getTreeHash(/*ignore_aliases=*/ false);
        alias = std::string(reserved_name_prefix) + "conditional_leaf_" + toString(hash.low64) + "_" + toString(hash.high64);
        value->setAlias(alias);
    }
    return makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(alias));
}

ASTPtr makeMongoConditionalLeaf(const ASTPtr & value, const ASTPtr & converts)
{
    if (const auto * literal = converts->as<ASTLiteral>(); literal && literal->value == Field(true))
        return makeMongoDynamicResult(value);
    if (value->as<ASTLiteral>() || value->as<ASTIdentifier>())
    {
        auto index = makeASTFunction("if", converts->clone(), makeLiteral(Field(UInt64(1))), makeLiteral(Field(UInt64(2))));
        return makeASTFunction("tupleElement", makeASTFunction("tuple", makeMongoDynamicResult(value), value->clone()), std::move(index));
    }
    auto type_name = makeMongoConditionalLeafTypeName(value);
    return makeASTFunction(
        "CAST", value->clone(), makeASTFunction("if", converts->clone(), makeLiteral(Field(String("Dynamic"))), std::move(type_name)));
}

/** The translated results of a `$cond`, `$switch` or `$ifNull`, whose JSON are `results`. When one of
  * them may be a boolean and another one is not one, all of them are converted to `Dynamic`, each keeping
  * the type of its own value: the common type of a `Bool` and a number is a number or a `Bool`, so an
  * `if` would convert the chosen value even when the boolean is in a result that is not chosen.
  * An integer literal goes into the `Dynamic` as an `Int64`, as a wire insert stores it.
  *
  * The conditionals among the results, at any depth, are converted together with the outermost one,
  * whose results they are, so the decision covers their results too - the leaves, see
  * `collectMongoConditionalLeaves` - and is made once, see `mongo_conditional_leaves`: a nested
  * conditional that answers a `Bool` field must not have the outer `if` convert it to a number.
  * A leaf that always answers a boolean converts all of them right away. A leaf that may answer one -
  * a field, or an operator such as `$arrayElemAt` of an array of booleans, see `mayHoldMongoBoolean` -
  * is only told from a number by its type, so the categories of the types of the leaves (see
  * `makeMongoTypeCategory`) are compared, in a constant that the analyzer folds, and the leaves are
  * converted when they mix a boolean with something else. A `NULL` and a string literal have no
  * category and do not count. Each leaf is present in the query once, and other expressions refer to its
  * type through an alias, see `makeMongoConditionalLeafTypeName`, so the size of the query grows linearly
  * with the nesting, also through operators between the conditionals.
  */
ASTs makeMongoConditionalResults(const VectorWithMemoryTracking<const rapidjson::Value *> & results)
{
    /// A conditional nested into an enclosing one, which has decided for its results already.
    if (!results.empty() && mongo_conditional_leaves.contains(results.front()))
    {
        ASTs translated;
        translated.reserve(results.size());
        for (const auto * result : results)
        {
            const auto & leaf = mongo_conditional_leaves.at(result);
            if (!leaf.converts)
                translated.push_back(parseMarkingBoolean(*result));
            else
                translated.push_back(makeMongoConditionalLeaf(leaf.translated, leaf.converts));
        }
        return translated;
    }

    VectorWithMemoryTracking<const rapidjson::Value *> leaves;
    VectorWithMemoryTracking<const rapidjson::Value *> all;
    collectMongoConditionalLeaves(results, leaves, all);

    const bool all_boolean = std::ranges::all_of(results, [](const auto * result) { return isMongoBooleanExpression(*result); });
    const bool any_boolean = std::ranges::any_of(leaves, [](const auto * leaf) { return isMongoBooleanExpression(*leaf); });
    const bool any_may_be_boolean = std::ranges::any_of(leaves, [](const auto * leaf) { return mayHoldMongoBoolean(*leaf); });

    if (all_boolean || (!any_boolean && (!any_may_be_boolean || leaves.size() < 2)))
    {
        ASTs translated;
        translated.reserve(results.size());
        for (const auto * result : results)
            translated.push_back(parseMarkingBoolean(*result));
        return translated;
    }

    ASTs translated_leaves;
    translated_leaves.reserve(leaves.size());
    for (const auto * leaf : leaves)
        translated_leaves.push_back(parseMarkingBoolean(*leaf));

    ASTPtr converts = makeLiteral(Field(false));
    if (any_boolean)
        converts = makeLiteral(Field(true));
    else
    {
        auto categories = makeASTFunction("array");
        for (const auto & value : translated_leaves)
        {
            if (const auto * literal = value->as<ASTLiteral>())
            {
                const auto type = literal->value.getType();
                if (type == Field::Types::Null || type == Field::Types::String)
                    continue;
            }
            categories->arguments->children.push_back(makeMongoTypeCategory(makeMongoConditionalLeafTypeName(value)));
        }
        if (categories->arguments->children.size() >= 2)
            converts = makeASTFunction(
                "match",
                makeASTFunction("arrayStringConcat", makeASTFunction("arrayDistinct", std::move(categories)), makeLiteral(Field(String("|")))),
                makeLiteral(Field(String(R"(Bool.*\||\|.*Bool)"))));
    }

    if (const auto * literal = converts->as<ASTLiteral>(); literal && literal->value == Field(false))
    {
        /// Nothing is converted: the results are translated as they are, nested conditionals too.
        ASTs translated;
        translated.reserve(results.size());
        for (const auto * result : results)
            translated.push_back(parseMarkingBoolean(*result));
        return translated;
    }

    SCOPE_EXIT({
        for (const auto * result : all)
            mongo_conditional_leaves.erase(result);
    });
    for (const auto * result : all)
        mongo_conditional_leaves.emplace(result, MongoConditionalLeaf{});
    for (size_t i = 0; i < leaves.size(); ++i)
        mongo_conditional_leaves[leaves[i]] = MongoConditionalLeaf{converts, std::move(translated_leaves[i])};

    ASTs translated;
    translated.reserve(results.size());
    for (const auto * result : results)
    {
        const auto & leaf = mongo_conditional_leaves.at(result);
        if (!leaf.converts)
            translated.push_back(parseMarkingBoolean(*result));
        else
            translated.push_back(makeMongoConditionalLeaf(leaf.translated, leaf.converts));
    }
    return translated;
}

/** The arguments of the arithmetic operator `name`, see `withNumericOperand`. An expression that
  * always answers a boolean is rejected right away, as a boolean literal is. Any other operator that
  * may answer a boolean (see `mayHoldMongoBoolean`) - a conditional with a field among its results,
  * `$arrayElemAt` of an array of booleans - is checked by its type, and when it is a `Dynamic` (see
  * `makeMongoConditionalResults`), throws in the rows where it holds a `Bool`, see
  * `withNumericCheck`: ClickHouse takes a `Bool` for the `UInt8` `0` or `1`.
  */
ASTs parseNumericArguments(const rapidjson::Value & value, std::string_view name)
{
    const auto message = fmt::format("'{}' only supports numeric types, not a boolean", name);
    VectorWithMemoryTracking<const rapidjson::Value *> operands;
    if (value.IsArray())
    {
        for (const auto & operand : value.GetArray())
            operands.push_back(&operand);
    }
    else
        operands.push_back(&value);
    for (const auto * operand : operands)
        if (isMongoBooleanExpression(*operand))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", message);

    auto arguments = parseArguments(value);
    chassert(arguments.size() == operands.size());
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        arguments[i] = withNumericOperand(std::move(arguments[i]), name);
        /// A field is checked by `withNumericOperand` already.
        if (operands[i]->IsObject() && mayHoldMongoBoolean(*operands[i]))
            arguments[i] = withValue(std::move(arguments[i]), [&](const ASTPtr & operand) { return withNumericCheck(operand, message); });
    }
    return arguments;
}

/// `base` raised to the power `exponent`, multiplied out exactly, see `makePower`.
ASTPtr makeExactIntegerPower(const ASTPtr & base, UInt64 exponent)
{
    const auto checked_multiply = [](const ASTPtr & left, const ASTPtr & right)
    {
        auto approximate
            = makeASTFunction("multiply", makeASTFunction("toFloat64", left->clone()), makeASTFunction("toFloat64", right->clone()));
        auto magnitude = makeASTFunction("abs", approximate->clone());
        return withIntegerOverflowCheck(
            makeASTFunction("multiply", left->clone(), right->clone()), std::move(approximate), std::move(magnitude));
    };

    /// The power of a value other than `0`, `1` and `-1` overflows a 64-bit integer at the exponent
    /// 64, and the power of those is the same for any exponent of the same parity above it, so
    /// the exponent is reduced, and the depth of the multiplications below stays small.
    if (exponent > 64)
        exponent = 64 + exponent % 2;
    if (exponent == 0)
        /// `1`, and `NULL` for a `NULL`.
        return makeASTFunction("plus", makeASTFunction("multiply", base->clone(), makeLiteral(Field(UInt64(0)))), makeLiteral(Field(UInt64(1))));

    /// Exponentiation by squaring. Every product is used several times - in the next product and
    /// in the check of its overflow - so it is bound once (see `withValue`), and the size of the
    /// expression stays linear in the number of steps.
    std::function<ASTPtr(const ASTPtr &, const ASTPtr &, UInt64)> step;
    step = [&](const ASTPtr & square, const ASTPtr & result, UInt64 remaining) -> ASTPtr
    {
        ASTPtr next_result = result;
        if (remaining & 1)
            next_result = result ? checked_multiply(result, square) : square->clone();
        remaining >>= 1;
        if (!remaining)
            return next_result;
        const auto with_next_square = [&](const ASTPtr & bound_result)
        {
            return withValue(checked_multiply(square, square), [&](const ASTPtr & bound_square)
            {
                return step(bound_square, bound_result, remaining);
            });
        };
        if (!next_result)
            return with_next_square(nullptr);
        return withValue(next_result, with_next_square);
    };
    return step(base, nullptr, exponent);
}

/** The lowering of `$pow`. `pow` computes in `Float64`, while Mongo keeps the result of integers an
  * integer as long as it fits a 64-bit integer, and the result of a decimal a decimal. With an
  * integer base and a non-negative integer constant as the exponent, which is how a power is
  * usually written, the result is multiplied out exactly, and an overflow is an error, as for
  * `$multiply`. The type of the base is only known when the query is analyzed, so both lowerings
  * are converted to the type of the one that the constant condition chooses. A negative exponent
  * gives a double in Mongo, as `pow` does. Any other power of integers - with an exponent that is
  * not a constant - is computed by `pow`, and a result that a `Float64` may not hold exactly, of
  * `2^53` or more, is an error instead. A decimal operand is rejected.
  */
ASTPtr makePower(const ASTPtr & base_argument, const ASTPtr & exponent_argument)
{
    std::optional<UInt64> constant_exponent;
    if (const auto * literal = exponent_argument->as<ASTLiteral>())
    {
        if (literal->value.getType() == Field::Types::UInt64)
            constant_exponent = literal->value.safeGet<UInt64>();
        else if (literal->value.getType() == Field::Types::Int64 && literal->value.safeGet<Int64>() >= 0)
            constant_exponent = static_cast<UInt64>(literal->value.safeGet<Int64>());
    }

    return withValue(base_argument, [&](const ASTPtr & base)
    {
        return withValue(exponent_argument, [&](const ASTPtr & exponent)
        {
            const auto type_matches = [](const ASTPtr & value, const char * pattern)
            {
                return makeASTFunction("match", makeASTFunction("toTypeName", value->clone()), makeLiteral(Field(String(pattern))));
            };
            constexpr auto integer_pattern = R"(^(Nullable\(|LowCardinality\()*U?Int\d+\)*$)";
            constexpr auto decimal_pattern = R"(^(Nullable\(|LowCardinality\()*Decimal)";

            auto floating = makeASTFunction("pow", base->clone(), exponent->clone());
            auto is_decimal = makeASTFunction("or", type_matches(base, decimal_pattern), type_matches(exponent, decimal_pattern));
            auto are_integers = makeASTFunction("and", type_matches(base, integer_pattern), type_matches(exponent, integer_pattern));

            ASTPtr result;
            if (constant_exponent)
            {
                auto exact = makeExactIntegerPower(base, *constant_exponent);
                auto type = makeASTFunction(
                    "if", are_integers->clone(), makeASTFunction("toTypeName", exact->clone()), makeASTFunction("toTypeName", floating->clone()));
                result = makeASTFunction(
                    "if",
                    std::move(are_integers),
                    makeASTFunction("CAST", std::move(exact), type),
                    makeASTFunction("CAST", std::move(floating), type->clone()));
            }
            else
            {
                result = withRowGuard(
                    floating,
                    makeASTFunction(
                        "and",
                        std::move(are_integers),
                        makeASTFunction("greaterOrEquals", makeASTFunction("abs", floating->clone()), makeLiteral(Field(Float64(9007199254740992.0))))),
                    "The result of '$pow' of integers is too large to be computed exactly: use a constant exponent");
            }
            result = withGuard(std::move(result), std::move(is_decimal), "'$pow' of a decimal is not supported");

            /** The type of the value of a `Dynamic` operand is only known in each row, while the
              * lowering above is chosen by the types of the operands, so the power of a `Dynamic` is
              * computed by `pow`. A decimal held by it is rejected, as a decimal operand is, and so
              * is a power of integers held by it that a `Float64` may not hold exactly.
              */
            constexpr auto runtime_integer_pattern = R"(^(Nullable\(|LowCardinality\()*U?Int\d+\)*$)";
            auto has_dynamic = makeASTFunction("or", makeHasRuntimeType(base), makeHasRuntimeType(exponent));
            auto runtime_integers = makeASTFunction(
                "and",
                std::move(has_dynamic),
                makeASTFunction("match", makeRuntimeTypeName(base), makeLiteral(Field(String(runtime_integer_pattern)))),
                makeASTFunction("match", makeRuntimeTypeName(exponent), makeLiteral(Field(String(runtime_integer_pattern)))));
            result = withRowGuard(
                std::move(result),
                makeASTFunction("or", makeIsDynamicHoldingDecimal(base), makeIsDynamicHoldingDecimal(exponent)),
                "'$pow' of a decimal is not supported");
            result = withRowGuard(
                std::move(result),
                makeASTFunction(
                    "and",
                    std::move(runtime_integers),
                    makeASTFunction(
                        "greaterOrEquals",
                        makeASTFunction("abs", makeASTFunction("pow", base->clone(), exponent->clone())),
                        makeLiteral(Field(Float64(9007199254740992.0))))),
                "The result of '$pow' of integers held by a field of values of different types is too large to be computed exactly");

            /// Mongo rejects zero raised to a negative exponent, for which `pow` returns an
            /// infinity. A `null` operand makes the result `null` first, see `withRowGuard`.
            if (constant_exponent)
                return result;
            return withRowGuard(
                std::move(result),
                makeASTFunction(
                    "and",
                    makeASTFunction("equals", base->clone(), makeLiteral(Field(UInt64(0)))),
                    makeASTFunction("less", exponent->clone(), makeLiteral(Field(UInt64(0))))),
                "'$pow' cannot raise zero to a negative exponent");
        });
    });
}

ASTPtr parseOperator(std::string_view name, const rapidjson::Value & argument)
{
    /// Every argument of `$ifNull` may be its result, so a boolean among them is kept apart from
    /// a number, as for the results of `$cond`, see `makeMongoConditionalResults`.
    if (name == "$ifNull")
    {
        VectorWithMemoryTracking<const rapidjson::Value *> operands;
        if (argument.IsArray())
        {
            for (const auto & operand : argument.GetArray())
                operands.push_back(&operand);
        }
        else
            operands.push_back(&argument);
        return makeFunction("coalesce", makeMongoConditionalResults(operands));
    }

    if (auto it = direct_functions.find(name); it != direct_functions.end())
    {
        static const UnorderedSetWithMemoryTracking<std::string_view> numeric_functions
            = {"$abs", "$ceil", "$floor", "$round", "$trunc", "$exp", "$mod"};
        if (numeric_functions.contains(name))
            return makeFunction(it->second, parseNumericArguments(argument, name));
        return makeFunction(it->second, parseArguments(argument));
    }

    if (name == "$pow")
    {
        auto arguments = parseNumericArguments(argument, name);
        requireArgumentCount(name, arguments, 2);
        return makePower(arguments[0], arguments[1]);
    }

    /// Mongo converts a `null` to the empty string, while `upper` and `lower` keep a `NULL`.
    if (name == "$toUpper" || name == "$toLower")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 1);
        return makeASTFunction(
            name == "$toUpper" ? "upper" : "lower", makeASTFunction("ifNull", arguments[0], makeLiteral(Field(String()))));
    }

    /// Mongo rejects a division by zero and the square root of a negative number, for which
    /// `divide` and `sqrt` return an infinity and `NaN`. The checked operand is bound once (see
    /// `withValue`).
    if (name == "$divide")
    {
        auto arguments = parseNumericArguments(argument, name);
        requireArgumentCount(name, arguments, 2);
        return withValues(arguments, [&](const ASTs & values)
        {
            const auto & dividend = values[0];
            const auto & divisor = values[1];
            /** The quotient of decimals keeps the scale of the dividend, so `5 / 2` of decimals would
              * be `2`, while Mongo keeps the fraction of a decimal quotient. When either operand is
              * a decimal, the dividend is widened to a `Decimal256` with at least 20 digits after the
              * point, as for `$avg`. The choice is made by the types, which are constants, see
              * `makeConstantChoice`.
              */
            auto has_decimal = makeASTFunction(
                "match",
                makeASTFunction("toTypeName", makeASTFunction("tuple", dividend->clone(), divisor->clone())),
                makeLiteral(Field(String(R"(\bDecimal)"))));
            auto widened_dividend = makeASTFunction(
                "tupleElement",
                makeASTFunction(
                    "tuple",
                    makeASTFunction(
                        "plus", dividend->clone(), makeASTFunction("toDecimal256", makeLiteral(Field(UInt64(0))), makeLiteral(Field(UInt64(20))))),
                    dividend->clone()),
                makeASTFunction("if", std::move(has_decimal), makeLiteral(Field(UInt64(1))), makeLiteral(Field(UInt64(2)))));
            /// Mongo returns `null` when either operand is `null`, before it looks at the divisor.
            auto quotient = withRowGuard(
                makeASTFunction("divide", std::move(widened_dividend), divisor->clone()),
                makeASTFunction(
                    "and",
                    makeASTFunction("isNotNull", dividend->clone()),
                    makeASTFunction("equals", divisor->clone(), makeLiteral(Field(UInt64(0))))),
                "'$divide' cannot divide by zero");
            /// The type of a decimal held by a `Dynamic` is only known in each row, while the
            /// widening above is chosen by the type of the operand, so such a quotient would keep
            /// the scale of the dividend. It is rejected instead.
            return withRowGuard(
                std::move(quotient),
                makeASTFunction("or", makeIsDynamicHoldingDecimal(dividend), makeIsDynamicHoldingDecimal(divisor)),
                "'$divide' of a decimal held by a field of values of different types is not supported");
        });
    }

    if (name == "$sqrt")
    {
        auto arguments = parseNumericArguments(argument, name);
        requireArgumentCount(name, arguments, 1);
        return withValue(arguments[0], [](const ASTPtr & value)
        {
            return withRowGuard(
                makeASTFunction("sqrt", value->clone()),
                makeASTFunction("less", value->clone(), makeLiteral(Field(UInt64(0)))),
                "The argument of '$sqrt' must be greater than or equal to 0");
        });
    }

    /// Mongo rejects the logarithm of a number that is not positive, for which `log` and `log10`
    /// return an infinity or `NaN`. `NaN` fails no comparison and stays `NaN`, a `NULL` stays `NULL`.
    if (name == "$ln" || name == "$log10")
    {
        auto arguments = parseNumericArguments(argument, name);
        requireArgumentCount(name, arguments, 1);
        return withValue(arguments[0], [&](const ASTPtr & value)
        {
            return withRowGuard(
                makeASTFunction(name == "$ln" ? "log" : "log10", value->clone()),
                makeASTFunction("lessOrEquals", value->clone(), makeLiteral(Field(UInt64(0)))),
                fmt::format("The argument of '{}' must be a positive number", name));
        });
    }

    /// A computed boolean converts to `"true"` or `"false"`, as a boolean field does, rather than
    /// to the `"1"` or `"0"` of the `UInt8` of a ClickHouse comparison.
    if (name == "$toString")
    {
        auto arguments = parseArgumentsMarkingBoolean(argument);
        requireArgumentCount(name, arguments, 1);
        return makeToString(arguments[0]);
    }

    /// The boolean operators take the Mongo truth value of their arguments, see `makeTruthValue`:
    /// `null` is false, so `{"$not": [null]}` is true, and a string is true rather than an error.
    if (name == "$not")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 1);
        return makeASTFunction("not", makeTruthValue(arguments[0]));
    }

    if (name == "$and" || name == "$or")
    {
        auto arguments = parseArguments(argument);
        /// Mongo's `{"$and": []}` is true and `{"$or": []}` is false; `and` and `or` take at least
        /// two arguments.
        if (arguments.empty())
            return makeLiteral(Field(name == "$and"));
        for (auto & element : arguments)
            element = makeTruthValue(element);
        if (arguments.size() == 1)
            return arguments.front();
        return makeFunction(name == "$and" ? "and" : "or", std::move(arguments));
    }

    if (name == "$eq" || name == "$ne" || name == "$lt" || name == "$lte" || name == "$gt" || name == "$gte")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 2);
        return makeComparison(name, arguments[0], arguments[1]);
    }

    if (auto it = date_part_functions.find(name); it != date_part_functions.end())
    {
        /// Either the date itself, or the document `{"date" : ..., "timezone" : ...}`.
        ASTs arguments;
        ASTPtr timezone;
        if (argument.IsObject() && argument.HasMember("date"))
        {
            arguments.push_back(parseMongoAggregateExpression(argument["date"]));
            timezone = parseDateTimezone(argument, name, {"date"});
        }
        else
        {
            arguments = parseArguments(argument);
            requireArgumentCount(name, arguments, 1);
            timezone = makeLiteral(Field(String("UTC")));
        }
        if (it->second.mode)
            arguments.push_back(makeLiteral(Field(*it->second.mode)));
        arguments.push_back(std::move(timezone));
        return makeFunction(it->second.function, std::move(arguments));
    }

    if (auto it = folded_functions.find(name); it != folded_functions.end())
    {
        auto arguments = parseNumericArguments(argument, name);
        if (arguments.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' takes at least one argument", name);
        if (arguments.size() > max_folded_operands)
            throw Exception(
                ErrorCodes::TOO_DEEP_AST,
                "'{}' has {} operands, more than {}",
                name,
                arguments.size(),
                max_folded_operands);
        /// The operands are bound once, as they appear both in the result and in the computation
        /// that checks it, see `withIntegerOverflowCheck`.
        return withValues(arguments, [&](const ASTs & operands)
        {
            ASTs approximate_operands;
            ASTs magnitude_operands;
            approximate_operands.reserve(operands.size());
            magnitude_operands.reserve(operands.size());
            for (const auto & operand : operands)
            {
                approximate_operands.push_back(makeASTFunction("toFloat64", operand->clone()));
                magnitude_operands.push_back(makeASTFunction("abs", approximate_operands.back()->clone()));
            }
            ASTPtr exact = makeBalancedFold(it->second, operands, 0, operands.size());
            ASTPtr approximate = makeBalancedFold(it->second, approximate_operands, 0, approximate_operands.size());
            ASTPtr magnitude = makeBalancedFold(it->second, magnitude_operands, 0, magnitude_operands.size());
            auto checked = withIntegerOverflowCheck(exact, std::move(approximate), std::move(magnitude));
            /// A floating point result is computed in the order of the operands instead, see
            /// `makeSequentialFloatFold`, and converted to the type of the balanced one. The type
            /// name is a constant, so only one of the branches survives the analysis. The other one
            /// is still evaluated with the old analyzer and `short_circuit_function_evaluation =
            /// 'disable'`, where its conversion of a result of integers or decimals, computed as a
            /// finite double close to the exact one, is in the range of the type whenever the exact
            /// result is.
            if (operands.size() > 2)
            {
                /** The result is a floating point number when its type is a floating point one, a
                  * constant. A `Dynamic` result has the type of its value in each row, which is a
                  * floating point one when one of the operands holds a floating point number, see
                  * `makeRuntimeTypeName`, so then the choice is made for each row.
                  */
                const String float_type_pattern = R"(^(Nullable\(|LowCardinality\()*B?Float)";
                ASTs runtime_float_operands;
                runtime_float_operands.reserve(operands.size());
                for (const auto & operand : operands)
                    runtime_float_operands.push_back(
                        makeASTFunction("match", makeRuntimeTypeName(operand), makeLiteral(Field(float_type_pattern))));
                auto is_float = makeASTFunction(
                    "multiIf",
                    makeASTFunction("match", makeASTFunction("toTypeName", exact->clone()), makeLiteral(Field(float_type_pattern))),
                    makeLiteral(Field(true)),
                    makeIsDynamic(exact),
                    makeASTFunction("ifNull", makeFunction("or", std::move(runtime_float_operands)), makeLiteral(Field(false))),
                    makeLiteral(Field(false)));
                /// A `NULL` literal makes the type `Nullable(Nothing)`, which nothing converts to.
                auto type = makeASTFunction(
                    "replaceRegexpOne",
                    makeASTFunction("toTypeName", exact->clone()),
                    makeLiteral(Field(String("^Nullable\\(Nothing\\)$"))),
                    makeLiteral(Field(String("Nullable(Float64)"))));
                auto sequential = makeASTFunction("CAST", makeSequentialFloatFold(it->second, operands), std::move(type));
                checked = makeASTFunction("if", std::move(is_float), std::move(sequential), std::move(checked));
            }
            if (name != "$add")
                return checked;
            /// The sum is a date exactly when one of the operands is, see `date_arithmetic_message`.
            /// A date held by a `Dynamic` or a `Variant` operand is only known in each row.
            ASTs runtime_dates;
            runtime_dates.reserve(operands.size());
            for (const auto & operand : operands)
                runtime_dates.push_back(makeIsDynamicHoldingDate(operand));
            return withRowGuard(
                withGuard(std::move(checked), makeIsDate(exact), date_arithmetic_message),
                runtime_dates.size() == 1 ? runtime_dates.front() : makeFunction("or", std::move(runtime_dates)),
                date_arithmetic_message);
        });
    }

    if (name == "$subtract")
    {
        auto arguments = parseNumericArguments(argument, name);
        requireArgumentCount(name, arguments, 2);
        return withValue(arguments[0], [&](const ASTPtr & minuend)
        {
            return withValue(arguments[1], [&](const ASTPtr & subtrahend)
            {
                auto checked = withGuard(
                    withIntegerOverflowCheck(
                        makeASTFunction("minus", minuend->clone(), subtrahend->clone()),
                        makeASTFunction(
                            "minus", makeASTFunction("toFloat64", minuend->clone()), makeASTFunction("toFloat64", subtrahend->clone())),
                        makeASTFunction(
                            "plus",
                            makeASTFunction("abs", makeASTFunction("toFloat64", minuend->clone())),
                            makeASTFunction("abs", makeASTFunction("toFloat64", subtrahend->clone())))),
                    makeASTFunction("or", makeIsDate(minuend), makeIsDate(subtrahend)),
                    date_arithmetic_message);
                /// A date held by a `Dynamic` or a `Variant` operand is only known in each row.
                return withRowGuard(
                    std::move(checked),
                    makeASTFunction("or", makeIsDynamicHoldingDate(minuend), makeIsDynamicHoldingDate(subtrahend)),
                    date_arithmetic_message);
            });
        });
    }

    if (name == "$toLong" || name == "$toDouble" || name == "$toBool")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 1);
        if (name == "$toLong")
            return makeToLong(arguments[0]);
        if (name == "$toDouble")
            return makeToDouble(arguments[0]);
        return makeToBool(arguments[0]);
    }

    if (name == "$literal")
    {
        auto constant = tryParseMongoConstant(argument);
        if (!constant)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only a scalar is supported as the argument of '$literal'");
        return constant;
    }

    if (name == "$size")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 1);
        /** `$size` is defined on arrays only. A string also has a `length`, so mapping `$size`
          * onto it directly would count the bytes of a string instead of rejecting it the way
          * Mongo does. Unlike the `$size` of a filter, which is a predicate and can simply not
          * match, this one has to produce a value, so the rejection is a `throwIf` on the type
          * of the argument: the type name is a constant, and a non-array argument fails when
          * the query is analyzed. For a `Dynamic` it is the type of the value in each row (see
          * `makeIsRuntimeArray`), and a row that does not hold an array fails when it is read.
          * The size is `NULL` only for such a row, so it is not `Nullable`.
          */
        /// The argument is used several times, so it is bound once (see `withValue`).
        return withValue(arguments[0], [](const ASTPtr & value)
        {
            auto guard = makeASTFunction(
                "throwIf",
                makeASTFunction("not", makeIsRuntimeArray(value)),
                makeLiteral(Field(String("The argument of '$size' must be an array"))));
            return makeASTFunction("plus", makeASTFunction("assumeNotNull", makeRuntimeArraySize(value)), std::move(guard));
        });
    }

    if (name == "$toDecimal")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 1);
        return makeToDecimal(arguments[0]);
    }

    /// A computed boolean is rejected, as a boolean field is, rather than read as the number of
    /// milliseconds `0` or `1`.
    if (name == "$toDate")
    {
        auto arguments = parseArgumentsMarkingBoolean(argument);
        requireArgumentCount(name, arguments, 1);
        return makeToDate(arguments[0]);
    }

    /** An element past the end of the array is missing in Mongo, which `$ifNull` and the others
      * read as `null`, while `arrayElement` returns the default of the element type. So the
      * elements are taken with `arrayElementOrNull`.
      */
    if (name == "$first" || name == "$last")
    {
        /// Outside `$group`, `$first` and `$last` take an element of an array.
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 1);
        return makeASTFunction("arrayElementOrNull", arguments[0], makeLiteral(Field(name == "$first" ? Int64(1) : Int64(-1))));
    }

    if (name == "$arrayElemAt")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 2);
        /// Mongo indexes an array from zero and ClickHouse from one; a negative index counts from
        /// the end in both, and there `-1` already means the same element. Only a non-negative
        /// index is shifted. When the index is not a constant, its sign is known only at runtime,
        /// so the shift is chosen by a condition on it.
        const auto * index = arguments[1]->as<ASTLiteral>();
        if (index && index->value.getType() == Field::Types::Int64 && index->value.safeGet<Int64>() < 0)
            return makeASTFunction("arrayElementOrNull", arguments[0], arguments[1]);
        if (index)
            return makeASTFunction("arrayElementOrNull", arguments[0], makeASTFunction("plus", arguments[1], makeLiteral(Field(UInt64(1)))));

        return withValue(arguments[1], [&](const ASTPtr & value)
        {
            auto shifted_index = makeASTFunction(
                "if",
                makeASTFunction("less", value->clone(), makeLiteral(Field(Int64(0)))),
                value->clone(),
                makeASTFunction("plus", value->clone(), makeLiteral(Field(UInt64(1)))));
            return makeASTFunction("arrayElementOrNull", arguments[0], std::move(shifted_index));
        });
    }

    if (name == "$in")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 2);
        return makeMongoHas(arguments[1], arguments[0]);
    }

    if (name == "$split")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 2);
        return makeASTFunction("splitByString", arguments[1], arguments[0]);
    }

    if (name == "$substr" || name == "$substrBytes" || name == "$substrCP")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 3);
        /// A `null` or missing string is an empty string to Mongo, while `substring` and
        /// `substringUTF8` return `NULL` for it.
        arguments[0] = makeASTFunction("ifNull", std::move(arguments[0]), makeLiteral(Field(String())));
        const auto is_negative_constant = [](const ASTPtr & value)
        {
            const auto * literal = value->as<ASTLiteral>();
            return literal && literal->value.getType() == Field::Types::Int64 && literal->value.safeGet<Int64>() < 0;
        };
        const auto plus_one = [](const ASTPtr & value) { return makeASTFunction("plus", value, makeLiteral(Field(UInt64(1)))); };

        if (name == "$substrCP")
        {
            /// Mongo requires both the index and the count of `$substrCP` to be non-negative, while
            /// `substringUTF8` counts a negative offset from the end and treats a negative length
            /// as the number of characters to leave out at the end.
            if (is_negative_constant(arguments[1]) || is_negative_constant(arguments[2]))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The index and the count of '$substrCP' must not be negative");
            const auto non_negative = [](const ASTPtr & value) -> ASTPtr
            {
                if (value->as<ASTLiteral>())
                    return value;
                return withValue(value, [](const ASTPtr & checked)
                {
                    auto guard = makeASTFunction(
                        "throwIf",
                        makeASTFunction(
                            "ifNull", makeASTFunction("less", checked->clone(), makeLiteral(Field(Int64(0)))), makeLiteral(Field(false))),
                        makeLiteral(Field(String("The index and the count of '$substrCP' must not be negative"))));
                    return makeASTFunction(
                        "tupleElement", makeASTFunction("tuple", checked->clone(), std::move(guard)), makeLiteral(Field(UInt64(1))));
                });
            };
            /// Mongo counts the offset from zero, ClickHouse from one.
            return makeASTFunction("substringUTF8", arguments[0], plus_one(non_negative(arguments[1])), non_negative(arguments[2]));
        }

        /// Mongo counts the offset from zero, ClickHouse from one. A negative offset means an empty
        /// string to `$substr` and `$substrBytes`, while `substring` counts it from the end; it
        /// returns an empty string for the offset zero.
        ASTPtr offset;
        if (is_negative_constant(arguments[1]))
            offset = makeLiteral(Field(UInt64(0)));
        else if (arguments[1]->as<ASTLiteral>())
            offset = plus_one(arguments[1]);
        else
            offset = withValue(arguments[1], [&](const ASTPtr & start)
            {
                return makeASTFunction(
                    "if",
                    makeASTFunction("less", start->clone(), makeLiteral(Field(Int64(0)))),
                    makeLiteral(Field(UInt64(0))),
                    plus_one(start->clone()));
            });
        const char * function = "substring";
        /// A negative length means the rest of the string to `$substr` and `$substrBytes`, while to
        /// `substring` it is the number of characters to leave out at the end.
        const auto * length = arguments[2]->as<ASTLiteral>();
        if (length && length->value.getType() == Field::Types::Int64 && length->value.safeGet<Int64>() < 0)
            return makeASTFunction(function, arguments[0], offset);
        if (length)
            return makeASTFunction(function, arguments[0], offset, arguments[2]);
        return withValue(arguments[0], [&](const ASTPtr & string)
        {
            return withValue(arguments[2], [&](const ASTPtr & count)
            {
                return makeASTFunction(
                    "if",
                    makeASTFunction("less", count->clone(), makeLiteral(Field(Int64(0)))),
                    makeASTFunction(function, string->clone(), offset->clone()),
                    makeASTFunction(function, string->clone(), offset->clone(), count->clone()));
            });
        });
    }

    if (name == "$cond")
    {
        VectorWithMemoryTracking<const rapidjson::Value *> parts;
        if (argument.IsObject())
        {
            parts.push_back(&requireMember(argument, "if", name));
            parts.push_back(&requireMember(argument, "then", name));
            parts.push_back(&requireMember(argument, "else", name));
        }
        else if (argument.IsArray())
        {
            for (const auto & part : argument.GetArray())
                parts.push_back(&part);
        }
        else
            parts.push_back(&argument);
        if (parts.size() != 3)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' takes 3 arguments, got {}", name, parts.size());
        auto results = makeMongoConditionalResults({parts[1], parts[2]});
        return makeASTFunction(
            "if", makeTruthValue(parseMongoAggregateExpression(*parts[0])), std::move(results[0]), std::move(results[1]));
    }

    if (name == "$switch")
    {
        const auto & branches = requireMember(argument, "branches", name);
        if (!branches.IsArray() || branches.Empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'branches' of '$switch' must be a non empty array");
        VectorWithMemoryTracking<const rapidjson::Value *> result_values;
        for (const auto & branch : branches.GetArray())
            result_values.push_back(&requireMember(branch, "then", name));
        auto default_it = argument.FindMember("default");
        if (default_it != argument.MemberEnd())
            result_values.push_back(&default_it->value);
        auto results = makeMongoConditionalResults(result_values);

        ASTs arguments;
        size_t result_index = 0;
        for (const auto & branch : branches.GetArray())
        {
            arguments.push_back(makeTruthValue(parseMongoAggregateExpression(requireMember(branch, "case", name))));
            arguments.push_back(std::move(results[result_index]));
            ++result_index;
        }
        if (default_it != argument.MemberEnd())
        {
            arguments.push_back(std::move(results[result_index]));
            return makeFunction("multiIf", std::move(arguments));
        }

        /** Without a `default`, a document that no branch matches is an error in Mongo, not a
          * `null`. Every branch yields its value as a single element array, and the fallthrough an
          * empty one, which does not change the type of the result. The array is bound once (see
          * `withValue`), its element is the result, and the result is an error when the array is
          * empty. So no branch is copied, and the error depends only on whether a branch matched,
          * not on whether `multiIf` evaluates its branches lazily. `materialize` keeps the analyzer
          * from evaluating the check of constant branches up front, for a table that has no rows.
          */
        for (size_t i = 1; i < arguments.size(); i += 2)
            arguments[i] = makeASTFunction("array", std::move(arguments[i]));
        arguments.push_back(makeASTFunction("array"));
        auto matched_array = makeASTFunction("materialize", makeFunction("multiIf", std::move(arguments)));
        return withValue(std::move(matched_array), [](const ASTPtr & matched)
        {
            auto guard = makeASTFunction(
                "throwIf",
                makeASTFunction("empty", matched->clone()),
                makeLiteral(Field(String("'$switch' could not find a matching branch for an input, and no default was specified"))));
            return makeASTFunction(
                "tupleElement",
                makeASTFunction(
                    "tuple", makeASTFunction("arrayElement", matched->clone(), makeLiteral(Field(UInt64(1)))), std::move(guard)),
                makeLiteral(Field(UInt64(1))));
        });
    }

    if (name == "$dateTrunc")
        return makeDateTrunc(argument);

    if (name == "$toInt")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 1);
        return makeToInt(arguments[0]);
    }

    if (name == "$regexMatch")
    {
        auto input = parseMongoAggregateExpression(requireMember(argument, "input", name));
        auto pattern = parseRegularExpressionField(argument, name);
        return makeASTFunction("match", input, makeLiteral(Field(pattern)));
    }

    if (name == "$rand")
        return makeASTFunction("randCanonical");

    if (name == "$log")
    {
        auto arguments = parseNumericArguments(argument, name);
        requireArgumentCount(name, arguments, 2);
        /// Mongo rejects a number that is not positive, and a base that is not positive or is `1`,
        /// see `$ln`.
        return withValues(arguments, [](const ASTs & values)
        {
            const auto & number = values[0];
            const auto & base = values[1];
            /// Mongo returns `null` when either operand is `null`, before it checks the domain of
            /// the other one, so each check holds only when the other operand is not `null`.
            auto checked_number = withRowGuard(
                makeASTFunction("log", number->clone()),
                makeASTFunction(
                    "and",
                    makeASTFunction("isNotNull", base->clone()),
                    makeASTFunction("lessOrEquals", number->clone(), makeLiteral(Field(UInt64(0))))),
                "The argument of '$log' must be a positive number");
            auto checked_base = withRowGuard(
                makeASTFunction("log", base->clone()),
                makeASTFunction(
                    "and",
                    makeASTFunction("isNotNull", number->clone()),
                    makeASTFunction(
                        "or",
                        makeASTFunction("lessOrEquals", base->clone(), makeLiteral(Field(UInt64(0)))),
                        makeASTFunction("equals", base->clone(), makeLiteral(Field(UInt64(1)))))),
                "The base of '$log' must be a positive number other than 1");
            return makeASTFunction("divide", std::move(checked_number), std::move(checked_base));
        });
    }

    if (name == "$cmp")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 2);
        /// Both operands are compared twice, so they are bound once (see `withValue`).
        return withValue(arguments[0], [&](const ASTPtr & left)
        {
            return withValue(arguments[1], [&](const ASTPtr & right)
            {
                return makeASTFunction(
                    "multiIf",
                    makeComparison("$lt", left->clone(), right->clone()),
                    makeLiteral(Field(Int64(-1))),
                    makeComparison("$gt", left->clone(), right->clone()),
                    makeLiteral(Field(Int64(1))),
                    makeLiteral(Field(Int64(0))));
            });
        });
    }

    if (name == "$indexOfBytes" || name == "$indexOfCP" || name == "$indexOfArray")
    {
        auto arguments = parseArguments(argument);
        if (arguments.size() != 2)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only the two argument form of '{}' is supported", name);
        /// Both count from zero and answer -1 when there is no match, while the ClickHouse
        /// functions count from one and answer 0.
        if (name == "$indexOfArray")
            return makeASTFunction("minus", makeMongoArraySearch("indexOf", arguments[0], arguments[1]), makeLiteral(Field(UInt64(1))));
        const char * function = name == "$indexOfBytes" ? "position" : "positionUTF8";
        return makeASTFunction("minus", makeFunction(function, std::move(arguments)), makeLiteral(Field(UInt64(1))));
    }

    if (name == "$trim" || name == "$ltrim" || name == "$rtrim")
    {
        /// `FindMember` requires a document, so the argument is checked before it is searched.
        auto input = parseMongoAggregateExpression(requireMember(argument, "input", name));
        if (argument.FindMember("chars") != argument.MemberEnd())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The 'chars' of '{}' is not supported", name);
        /** Mongo trims the null character, the ASCII whitespace and the Unicode spaces U+00A0,
          * U+1680 and U+2000 to U+200A by default, while `trimBoth` and the like trim only the
          * ASCII space, so the whitespace is removed with a regular expression instead.
          */
        static constexpr auto whitespace = R"([\x00\t\n\x0B\x0C\r \x{00A0}\x{1680}\x{2000}-\x{200A}]+)";
        if (name == "$trim")
            return makeASTFunction(
                "replaceRegexpAll",
                std::move(input),
                makeLiteral(Field(fmt::format("^{0}|{0}$", whitespace))),
                makeLiteral(Field(String())));
        return makeASTFunction(
            "replaceRegexpOne",
            std::move(input),
            makeLiteral(Field(name == "$ltrim" ? fmt::format("^{}", whitespace) : fmt::format("{}$", whitespace))),
            makeLiteral(Field(String())));
    }

    if (name == "$replaceOne" || name == "$replaceAll")
    {
        auto input = parseMongoAggregateExpression(requireMember(argument, "input", name));
        auto find = parseMongoAggregateExpression(requireMember(argument, "find", name));
        auto replacement = parseMongoAggregateExpression(requireMember(argument, "replacement", name));
        return makeASTFunction(name == "$replaceOne" ? "replaceOne" : "replaceAll", input, find, replacement);
    }

    if (name == "$slice")
    {
        auto arguments = parseArguments(argument);
        /// The count or the position is used several times, so it is bound once (see `withValue`).
        if (arguments.size() == 2)
        {
            return withValue(arguments[1], [&](const ASTPtr & count)
            {
                /// A negative count takes the elements at the end of the array.
                auto positive = makeASTFunction("greaterOrEquals", count->clone(), makeLiteral(Field(UInt64(0))));
                auto offset = makeASTFunction("if", positive, makeLiteral(Field(UInt64(1))), count->clone());
                return makeASTFunction("arraySlice", arguments[0], offset, makeASTFunction("abs", count->clone()));
            });
        }
        if (arguments.size() == 3)
        {
            /// The array is used twice as well, so it is bound once too.
            return withValue(arguments[0], [&](const ASTPtr & array)
            {
                return withValue(arguments[1], [&](const ASTPtr & position)
                {
                    /** Mongo counts the position from zero, ClickHouse from one, and a negative
                      * position counts from the end in both. A negative position that reaches
                      * before the beginning of the array starts at the beginning in Mongo:
                      * `[[1, 2, 3], -15, 2]` is `[1, 2]`. `arraySlice` takes the elements that
                      * are out of the array off the count instead, and would return `[]`, so the
                      * position is clamped to the length of the array.
                      */
                    auto positive = makeASTFunction("greaterOrEquals", position->clone(), makeLiteral(Field(UInt64(0))));
                    auto from_end = makeASTFunction(
                        "greatest",
                        position->clone(),
                        makeASTFunction("negate", makeASTFunction("toInt64", makeASTFunction("length", array->clone()))));
                    auto offset = makeASTFunction(
                        "if", positive, makeASTFunction("plus", position->clone(), makeLiteral(Field(UInt64(1)))), std::move(from_end));
                    return makeASTFunction("arraySlice", array->clone(), std::move(offset), arguments[2]);
                });
            });
        }
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'$slice' takes two or three arguments, got {}", arguments.size());
    }

    /// The set operators compare numbers by value, also in an array of `Dynamic` elements, see
    /// `makeCanonicalDynamicNumber`.
    if (name == "$setUnion")
        return makeASTFunction("arrayDistinct", makeArrayWithCanonicalNumbers(makeMongoArrayConcat(parseArguments(argument))));

    if (name == "$concatArrays")
        return makeMongoArrayConcat(parseArguments(argument));

    if (name == "$setIntersection")
    {
        /// The distinct elements of the first array that each of the other arrays has.
        auto arguments = parseArguments(argument);
        if (arguments.empty())
            return makeASTFunction("array");
        auto element = make_intrusive<ASTIdentifier>("__mongo_element");
        ASTs conditions;
        for (size_t i = 1; i < arguments.size(); ++i)
            conditions.push_back(makeMongoHas(arguments[i], element));
        auto first = makeArrayWithCanonicalNumbers(arguments[0]);
        if (conditions.empty())
            return makeASTFunction("arrayDistinct", std::move(first));
        auto body = conditions.size() == 1 ? conditions[0] : makeFunction("and", std::move(conditions));
        return makeASTFunction(
            "arrayDistinct", makeASTFunction("arrayFilter", makeLambda("__mongo_element", std::move(body)), std::move(first)));
    }

    if (name == "$setDifference")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 2);
        auto element = make_intrusive<ASTIdentifier>("__mongo_element");
        auto body = makeASTFunction("not", makeMongoHas(arguments[1], element));
        /// The result is a set, which holds a value of the first array once however many times
        /// the array does.
        return makeASTFunction(
            "arrayDistinct",
            makeASTFunction(
                "arrayFilter", makeLambda("__mongo_element", std::move(body)), makeArrayWithCanonicalNumbers(arguments[0])));
    }

    if (name == "$setEquals")
    {
        /// Two sets are equal when each has every element of the other.
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 2);
        return withValue(arguments[0], [&](const ASTPtr & left)
        {
            return withValue(arguments[1], [&](const ASTPtr & right)
            {
                const auto contains_all = [](const ASTPtr & container, const ASTPtr & contained)
                {
                    auto element = make_intrusive<ASTIdentifier>("__mongo_element");
                    return makeASTFunction(
                        "arrayAll", makeLambda("__mongo_element", makeMongoHas(container, element)), contained->clone());
                };
                return makeASTFunction("and", contains_all(right, left), contains_all(left, right));
            });
        });
    }

    if (name == "$anyElementTrue" || name == "$allElementsTrue")
    {
        auto arguments = parseArguments(argument);
        requireArgumentCount(name, arguments, 1);
        auto body = makeTruthValue(make_intrusive<ASTIdentifier>("__mongo_element"));
        return makeASTFunction(
            name == "$anyElementTrue" ? "arrayExists" : "arrayAll", makeLambda("__mongo_element", std::move(body)), arguments[0]);
    }

    if (name == "$map" || name == "$filter")
    {
        auto input = parseMongoAggregateExpression(requireMember(argument, "input", name));
        auto variable = parseVariableName(argument, "this");
        /// The body of `$map` is the value of each element, so a comparison in it answers a boolean rather
        /// than the `UInt8` of a ClickHouse comparison, see `parseMarkingBoolean`.
        ASTPtr body;
        if (name == "$map")
            body = parseMarkingBoolean(requireMember(argument, "in", name));
        else
            body = makeTruthValue(parseMongoAggregateExpression(requireMember(argument, "cond", name)));
        auto mapped = makeASTFunction(
            name == "$map" ? "arrayMap" : "arrayFilter", makeLambda(variable, std::move(body)), std::move(input));
        if (auto limit_it = argument.FindMember("limit"); limit_it != argument.MemberEnd() && name == "$filter")
            return makeASTFunction(
                "arraySlice", std::move(mapped), makeLiteral(Field(UInt64(1))), parseMongoAggregateExpression(limit_it->value));
        return mapped;
    }

    if (name == "$dateToString")
    {
        auto date = parseMongoAggregateExpression(requireMember(argument, "date", name));
        ASTPtr timezone;
        std::optional<std::string_view> format;
        for (const auto & member : argument.GetObject())
        {
            auto member_name = stringView(member.name);
            if (member_name == "format")
                format = requireDateFormat(member.value, name);
            else if (member_name == "timezone")
                timezone = parseTimezoneValue(member.value, name);
            else if (member_name == "onNull")
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The 'onNull' of '{}' is not supported", name);
            else if (member_name != "date")
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown argument '{}' of '{}'", member_name, name);
        }

        /// Mongo formats a date in UTC unless asked otherwise, whatever the time zone of the
        /// column is. Its default format is an ISO 8601 date with milliseconds, which ends with
        /// the `Z` of UTC only when the date is formatted in UTC.
        bool in_utc = true;
        if (timezone)
        {
            const auto * literal = timezone->as<ASTLiteral>();
            in_utc = literal && literal->value.getType() == Field::Types::String
                && (literal->value.safeGet<String>() == "UTC" || literal->value.safeGet<String>() == "GMT"
                    || literal->value.safeGet<String>() == "Etc/UTC" || literal->value.safeGet<String>() == "Etc/GMT");
        }
        else
            timezone = makeLiteral(Field(String("UTC")));
        if (!format)
            format = in_utc ? "%Y-%m-%dT%H:%M:%S.%LZ" : "%Y-%m-%dT%H:%M:%S.%L";
        return makeDateToString(*format, date, timezone);
    }

    if (name == "$dateFromString")
    {
        auto text = parseMongoAggregateExpression(requireMember(argument, "dateString", name));
        for (const auto & member : argument.GetObject())
        {
            auto member_name = stringView(member.name);
            if (member_name == "onError" || member_name == "onNull")
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The '{}' of '{}' is not supported", member_name, name);
            if (member_name != "dateString" && member_name != "format" && member_name != "timezone")
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown argument '{}' of '{}'", member_name, name);
        }

        /// A text without an offset is read in `timezone`, or in UTC without it: without the time
        /// zone `parseDateTime` would read the text in the session's one, while every other date of
        /// this dialect - `$date` and `$toDate` - is UTC. The result is converted
        /// back to UTC, so that it is printed the same way as the other dates.
        ASTPtr timezone;
        if (auto timezone_it = argument.FindMember("timezone"); timezone_it != argument.MemberEnd())
            timezone = parseMongoAggregateExpression(timezone_it->value);
        else
            timezone = makeLiteral(Field(String("UTC")));

        ASTPtr parsed;
        if (auto format_it = argument.FindMember("format"); format_it != argument.MemberEnd())
        {
            auto format = translateDateFromStringFormat(requireDateFormat(format_it->value, name));
            parsed = makeASTFunction("parseDateTime", text, makeLiteral(Field(std::move(format))), timezone);
        }
        else
            parsed = makeASTFunction("parseDateTime64BestEffort", text, makeLiteral(Field(UInt64(3))), timezone);

        if (argument.HasMember("timezone"))
            parsed = makeASTFunction("toTimeZone", parsed, makeLiteral(Field(String("UTC"))));
        return parsed;
    }

    /** The calendar arithmetic of `$dateAdd`, `$dateSubtract` and `$dateDiff` happens in their
      * `timezone`, UTC by default: a day added across a daylight saving time transition is not 24
      * hours. ClickHouse computes it in the time zone of the date's type, so the date is converted
      * to one of that time zone first, and the result of `$dateAdd` back to UTC, the time zone of
      * every other date of this dialect.
      */
    if (name == "$dateAdd" || name == "$dateSubtract")
    {
        auto start = parseMongoAggregateExpression(requireMember(argument, "startDate", name));
        auto amount = parseMongoAggregateExpression(requireMember(argument, "amount", name));
        auto interval = makeASTFunction(dateIntervalFunction(requireMember(argument, "unit", name), name), std::move(amount));
        auto timezone = parseDateTimezone(argument, name, {"startDate", "unit", "amount"});
        auto zoned_start = makeASTFunction("toDateTime64", std::move(start), makeLiteral(Field(UInt64(3))), std::move(timezone));
        return makeASTFunction(
            "toTimeZone",
            makeASTFunction(name == "$dateAdd" ? "plus" : "minus", std::move(zoned_start), std::move(interval)),
            makeLiteral(Field(String("UTC"))));
    }

    if (name == "$dateDiff")
        return makeDateDiff(argument);

    if (name == "$regexFind" || name == "$regexFindAll")
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "'{}' is only supported as the value of a '$project' or a '$set' field, where its result document becomes "
            "the columns 'match', 'idx' and 'captures'",
            name);

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The aggregation operator '{}' is not supported", name);
}

}

ASTPtr parseMongoAggregateExpression(const rapidjson::Value & value)
{
    if (value.IsString())
    {
        auto text = stringView(value);
        if (text.starts_with("$$"))
        {
            auto variable = text.substr(2);
            if (variable == "NOW")
                return makeASTFunction("now64", makeLiteral(Field(UInt64(3))));

            /// A system variable stands for something the translation has no counterpart for - the
            /// document being processed, the pruning decision of `$redact`, the current cluster
            /// time. A user variable, which only `$map` and `$filter` can bind, names their lambda
            /// parameter, see `variableIdentifier`.
            static const UnorderedSetWithMemoryTracking<std::string_view> system_variables = {
                "ROOT", "CURRENT", "REMOVE", "DESCEND", "PRUNE", "KEEP", "CLUSTER_TIME", "SEARCH_META", "USER_ROLES"};
            if (variable.empty() || system_variables.contains(variable))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The aggregation system variable '{}' is not supported", text);
            return make_intrusive<ASTIdentifier>(variableIdentifier(variable));
        }
        if (text.starts_with("$"))
        {
            /// A field path names the column of the same name, dots included: the dialect maps a
            /// nested document field onto an `a.b` column.
            auto field = text.substr(1);
            if (field.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "'$' by itself is not a valid field path");
            /// Otherwise `$__mongo_variable_x` would be the variable `$$x`, see `reserved_name_prefix`.
            checkNameIsNotReserved(field);
            return make_intrusive<ASTIdentifier>(String(field));
        }
        return makeLiteral(Field(String(text)));
    }

    if (value.IsArray())
    {
        ASTs elements;
        elements.reserve(value.Size());
        for (const auto & element : value.GetArray())
            elements.push_back(parseMarkingBoolean(element));

        /** An element that is an expression whose type may be a `Bool` - a conditional with a field
          * among its results, say - is only told from a number by its type, which
          * `makeMongoArrayKeepingBooleans` reads for literals and fields only. So when there is one,
          * and no element is known to be a boolean already, every element that is an expression
          * is bound to the parameter of `withValue`, which is cheap to refer to. An expression is
          * still evaluated once.
          */
        const auto is_marked_boolean = [](const ASTPtr & element)
        {
            const auto * function = element->as<ASTFunction>();
            return function && function->name == "toBool";
        };
        const auto is_expression = [](const ASTPtr & element) { return !element->as<ASTLiteral>() && !element->as<ASTIdentifier>(); };
        bool binds = elements.size() >= 2 && std::ranges::none_of(elements, is_marked_boolean);
        if (binds)
        {
            binds = false;
            for (size_t i = 0; i < elements.size(); ++i)
                binds = binds || (is_expression(elements[i]) && mayHoldMongoBoolean(value[static_cast<rapidjson::SizeType>(i)]));
        }
        if (!binds)
            return makeMongoArrayKeepingBooleans(makeFunction("array", std::move(elements)));

        ASTs bound(elements.size());
        std::function<ASTPtr(size_t)> bind_from = [&](size_t i) -> ASTPtr
        {
            if (i == elements.size())
            {
                ASTs arguments;
                for (const auto & element : bound)
                    arguments.push_back(element->clone());
                return makeMongoArrayKeepingBooleans(makeFunction("array", std::move(arguments)));
            }
            if (!is_expression(elements[i]))
            {
                bound[i] = elements[i];
                return bind_from(i + 1);
            }
            return withValue(elements[i], [&, i](const ASTPtr & parameter)
            {
                bound[i] = parameter;
                return bind_from(i + 1);
            });
        };
        return bind_from(0);
    }

    if (value.IsObject())
    {
        if (auto constant = tryParseMongoConstant(value))
            return constant;

        if (value.MemberCount() != 1)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "An expression document must hold exactly one operator, got {}", value.MemberCount());

        const auto & member = *value.MemberBegin();
        auto name = stringView(member.name);
        if (!name.starts_with("$"))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "A document expression is only supported as the value of a '$project' or a '$set' field, where it becomes "
                "one column per leaf");
        return parseOperator(name, member.value);
    }

    if (auto constant = tryParseMongoConstant(value))
        return constant;

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot translate the aggregation expression");
}

ASTPtr parseMongoAggregateOutput(const rapidjson::Value & value)
{
    return parseMarkingBoolean(value);
}

ASTPtr parseMongoAggregateCondition(const rapidjson::Value & value)
{
    /// The operators that already answer a boolean, or `NULL`, which a condition takes as false
    /// the same way. They are kept as they are, so that a comparison of a column can still use
    /// the primary key.
    static const UnorderedSetWithMemoryTracking<std::string_view> boolean_operators
        = {"$eq", "$ne", "$lt", "$lte", "$gt", "$gte", "$and", "$or", "$not", "$in", "$regexMatch", "$anyElementTrue",
           "$allElementsTrue"};
    if (value.IsObject() && value.MemberCount() == 1 && boolean_operators.contains(stringView(value.MemberBegin()->name)))
        return parseMongoAggregateExpression(value);
    return makeTruthValue(parseMongoAggregateExpression(value));
}

ASTPtr makeMongoGroupKey(const ASTPtr & key)
{
    /// A constant is never a `Dynamic`, and keeping it as it is keeps the query short, such as the
    /// one of `countDocuments`, which groups by a constant.
    if (key->as<ASTLiteral>())
        return key;
    return makeValueWithCanonicalNumber(key);
}

ASTPtr makeMongoDynamicFieldElements(const std::string & field)
{
    const auto type = [](const char * name) { return makeLiteral(Field(String(name))); };
    auto identifier = make_intrusive<ASTIdentifier>(field);
    /// A `Dynamic` cannot be converted to an array while it also holds values that are not arrays,
    /// so each of those is wrapped into an array of itself first.
    return withValue(makeASTFunction("CAST", identifier->clone(), type("Dynamic")), [&](const ASTPtr & dynamic)
    {
        auto is_array = makeASTFunction("startsWith", makeASTFunction("dynamicType", dynamic->clone()), type("Array("));
        auto wrapped = makeASTFunction("CAST", makeASTFunction("array", dynamic->clone()), type("Dynamic"));
        return makeASTFunction(
            "CAST", makeASTFunction("if", std::move(is_array), dynamic->clone(), std::move(wrapped)), type("Array(Dynamic)"));
    });
}

ASTPtr makeMongoDynamicFieldMembership(const std::string & field, const ASTs & candidates, bool numbers, ASTPtr static_condition)
{
    const auto type = [](const char * name) { return makeLiteral(Field(String(name))); };
    auto identifier = make_intrusive<ASTIdentifier>(field);

    auto held_elements = makeMongoDynamicFieldElements(field);
    /// The elements of an `Array(Dynamic)` field, and of a field of any other type, where this only
    /// has to analyze.
    auto static_elements = makeASTFunction(
        "CAST", makeASTFunction("flatten", makeASTFunction("array", identifier->clone())), type("Array(Dynamic)"));
    auto elements = makeASTFunction("if", makeIsDynamic(identifier), std::move(held_elements), std::move(static_elements));

    ASTPtr membership;
    if (!numbers)
    {
        /// A `Dynamic` compares values of the same type by value. The literals are converted as one
        /// array, which keeps the query short for a long list of candidates.
        auto literals = makeASTFunction("array");
        auto others = makeASTFunction("array");
        for (const auto & candidate : candidates)
        {
            if (candidate->as<ASTLiteral>())
                literals->arguments->children.push_back(candidate->clone());
            else
                others->arguments->children.push_back(makeASTFunction("CAST", candidate->clone(), type("Dynamic")));
        }
        ASTPtr dynamic_candidates;
        if (!literals->arguments->children.empty())
            dynamic_candidates = makeASTFunction("CAST", std::move(literals), type("Array(Dynamic)"));
        if (!others->arguments->children.empty())
            dynamic_candidates = dynamic_candidates ? makeASTFunction("arrayConcat", std::move(dynamic_candidates), std::move(others))
                                                    : ASTPtr(std::move(others));
        membership = makeASTFunction("hasAny", std::move(dynamic_candidates), std::move(elements));
    }
    else
    {
        /** Mongo compares numbers by value whatever their types, while a `Dynamic` compares values of
          * different types by the names of the types, so numbers are compared by their text, the
          * shortest one that reads back as the same value: the `Int64` `7`, the `Float64` `7` and the
          * decimal `7.0` are all `7`, and decimals of different scales lose their trailing zeros, the
          * same way `makeCanonicalDynamicNumber` takes a decimal for the `Float64` of the same shortest
          * text. An element that is not a number - a string `7` - has no text to compare. The text of a
          * literal is written here, which keeps the query short for a long list of candidates. The
          * negative zero of a float is the number zero, so its text `-0` is taken for `0`. A decimal
          * that a `Float64` holds exactly is written as that `Float64`: the decimal
          * `0.00000095367431640625` is the double `9.5367431640625e-7`. It is so when the text of the
          * `Float64` read back as a decimal of scale 38 is the text of the decimal, which also keeps
          * a decimal of a larger scale as it is. The text of an integer or a float is already the
          * text of its `Float64` when that holds it exactly, and is left as it is otherwise.
          */
        const auto number_text = [](ASTPtr text)
        {
            return withValue(std::move(text), [](const ASTPtr & bound)
            {
                return withValue(makeASTFunction("toString", makeASTFunction("toFloat64OrNull", bound->clone())), [&](const ASTPtr & as_float)
                {
                    auto float_as_decimal = makeASTFunction(
                        "toString", makeASTFunction("toDecimal256OrNull", as_float->clone(), makeLiteral(Field(UInt64(38)))));
                    return makeASTFunction(
                        "multiIf",
                        makeASTFunction("equals", bound->clone(), makeLiteral(Field(String("-0")))),
                        makeLiteral(Field(String("0"))),
                        makeASTFunction("equals", std::move(float_as_decimal), bound->clone()),
                        as_float->clone(),
                        bound->clone());
                });
            });
        };
        auto candidate_texts = makeASTFunction("array");
        for (const auto & candidate : candidates)
        {
            const auto * literal = candidate->as<ASTLiteral>();
            const auto value_type = literal ? literal->value.getType() : Field::Types::Null;
            if (value_type == Field::Types::Int64)
                candidate_texts->arguments->children.push_back(makeLiteral(Field(toString(literal->value.safeGet<Int64>()))));
            else if (value_type == Field::Types::UInt64)
                candidate_texts->arguments->children.push_back(makeLiteral(Field(toString(literal->value.safeGet<UInt64>()))));
            else if (value_type == Field::Types::Float64)
            {
                Float64 number = literal->value.safeGet<Float64>();
                candidate_texts->arguments->children.push_back(makeLiteral(Field(number == 0 ? String("0") : toString(number))));
            }
            else
                candidate_texts->arguments->children.push_back(number_text(makeASTFunction("toString", candidate->clone())));
        }
        auto element = make_intrusive<ASTIdentifier>("__mongo_number_element");
        auto element_text = makeASTFunction(
            "if",
            makeASTFunction(
                "match", makeASTFunction("dynamicType", element->clone()), makeLiteral(Field(String("^(U?Int|B?Float|Decimal)")))),
            number_text(makeASTFunction("toString", element->clone())),
            makeLiteral(Field()));
        auto element_texts = makeASTFunction("arrayMap", makeLambda("__mongo_number_element", std::move(element_text)), std::move(elements));
        membership = makeASTFunction("hasAny", std::move(candidate_texts), std::move(element_texts));
    }

    auto has_dynamic_elements = makeASTFunction(
        "match", makeASTFunction("toTypeName", identifier->clone()), makeLiteral(Field(String(R"(^(Array\()*Dynamic)"))));
    return makeASTFunction("if", std::move(has_dynamic_elements), std::move(membership), std::move(static_condition));
}

ASTPtr makeMongoValuesNotDistinct(const ASTPtr & lhs, const ASTPtr & rhs)
{
    return withValue(lhs, [&](const ASTPtr & left)
    {
        return withValue(rhs, [&](const ASTPtr & right)
        {
            return makeASTFunction(
                "if",
                makeASTFunction("or", makeHasDynamic(left), makeHasDynamic(right)),
                makeASTFunction("isNotDistinctFrom", makeCanonicalDynamicValue(left), makeCanonicalDynamicValue(right)),
                makeASTFunction("isNotDistinctFrom", left->clone(), right->clone()));
        });
    });
}

ASTPtr makeMongoArrayHas(const ASTPtr & array, const ASTPtr & element)
{
    return makeMongoHas(array, element);
}

namespace
{

/** The keys of a preceding `$sort` as one expression to compare the documents of a group by: the
  * key itself for a single key, and a tuple of them for several, which compares lexicographically
  * the way a multiple key sort does.
  *
  * The direction has to be the same for every key, because a tuple has one order for the whole of
  * it: a sort by `{"a": 1, "b": -1}` is not the order of any tuple of `a` and `b`, so it is
  * rejected rather than answered in a different order.
  */
std::pair<ASTPtr, int> makeGroupOrderKey(const MongoGroupOrder & order, std::string_view accumulator)
{
    if (!order.keys_in_scope)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The accumulator '{}' reads the documents of the group in the order of the stream, and the keys the preceding '$sort' "
            "established are not fields of the documents the '$group' reads: sort right before the '$group', or keep the sort keys",
            accumulator);

    int direction = order.keys.front().second;
    for (const auto & key : order.keys)
        if (key.second != direction)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The accumulator '{}' after a '$sort' whose keys do not share one direction is not supported",
                accumulator);

    /** Every key is preceded by whether it is not `NULL`: Mongo orders `null` below every other
      * value, so a `NULL` key compares as the smallest one. The keys are a tuple even when there is
      * a single one, because a tuple is never `NULL` itself, and an aggregate function such as
      * `argMin` skips the rows whose argument is `NULL`. An array key is rejected, see
      * `makeMongoSortKey`.
      */
    auto keys = makeASTFunction("tuple");
    for (const auto & key : order.keys)
    {
        auto sort_key = makeMongoSortKey(key.first->clone());
        keys->arguments->children.push_back(makeMongoSortPrefix(key.first));
        keys->arguments->children.push_back(makeASTFunction("isNotNull", sort_key->clone()));
        keys->arguments->children.push_back(std::move(sort_key));
    }
    return {keys, direction};
}

/// The values of a group in the order of the stream: they are collected together with the sort key
/// and sorted by it, because `groupArray` appends them in the order the query reads the rows in.
ASTPtr makeOrderedGroupValues(ASTPtr value, const MongoGroupOrder & order, std::string_view accumulator)
{
    auto [key, direction] = makeGroupOrderKey(order, accumulator);
    auto pairs = makeASTFunction("groupArray", makeASTFunction("tuple", std::move(key), std::move(value)));
    /** The values of documents with equal keys - such as the elements a `$unwind` made of one
      * document, which all keep its key - stay in the order the query collected them in, which is
      * the order of the stream for them: their position breaks the tie, and the value itself does
      * not. A descending sort reverses the order of the keys, but not that of their positions.
      */
    auto position = make_intrusive<ASTIdentifier>("__mongo_position");
    auto sort_order = makeASTFunction(
        "tuple",
        makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>("x"), makeLiteral(Field(UInt64(1)))),
        direction == 1 ? ASTPtr(position) : makeASTFunction("negate", position));
    auto order_lambda = makeASTFunction(
        "lambda",
        makeASTFunction("tuple", make_intrusive<ASTIdentifier>("x"), make_intrusive<ASTIdentifier>("__mongo_position")),
        std::move(sort_order));
    auto positions = makeASTFunction("arrayEnumerate", pairs->clone());
    auto sorted = makeASTFunction(
        direction == 1 ? "arraySort" : "arrayReverseSort", std::move(order_lambda), std::move(pairs), std::move(positions));
    auto element = makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>("x"), makeLiteral(Field(UInt64(2))));
    return makeASTFunction("arrayMap", makeLambda("x", std::move(element)), std::move(sorted));
}

/** An aggregate function skips the rows in which its argument is `NULL`, while Mongo's `$first`,
  * `$last`, `$push` and the others keep a `null` value of a document as any other one. So the value
  * is wrapped into a tuple, which is never `NULL` itself, and unwrapped from the result.
  */
ASTPtr wrapIntoTuple(ASTPtr value)
{
    return makeASTFunction("tuple", std::move(value));
}

ASTPtr unwrapFromTuple(ASTPtr aggregated)
{
    return makeASTFunction("tupleElement", std::move(aggregated), makeLiteral(Field(UInt64(1))));
}

/// The same for an aggregate function that collects the values into an array.
ASTPtr unwrapArrayFromTuples(ASTPtr aggregated)
{
    auto element = makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>("x"), makeLiteral(Field(UInt64(1))));
    return makeASTFunction("arrayMap", makeLambda("x", std::move(element)), std::move(aggregated));
}

/** Whether `value` is a number to the numeric accumulators: an integer, a float or a decimal, also
  * when it is wrapped into `Nullable` or `LowCardinality`, which `toTypeName` keeps. `$sum`, `$avg`
  * and the standard deviations of Mongo skip any other value: a boolean - a ClickHouse `Bool` is a
  * `UInt8`, which `sum` and `avg` would add up -, a date, which `avg` would average into a date, a
  * string. The condition is a constant, and the accumulators are lowered to their `-If` forms with
  * it. The value is an argument of an aggregate function, which cannot nest, so the copies of it
  * here and below do not compound.
  */
ASTPtr makeIsAccumulatedNumber(const ASTPtr & value)
{
    return makeASTFunction(
        "match",
        makeASTFunction("toTypeName", value->clone()),
        makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*(U?Int\d+|B?Float\d+|Decimal\d*\(.*\))\)*$)"))));
}

/// Whether `value` is a decimal, also a `Nullable` or a `LowCardinality` one, which
/// `makeIsAccumulatedNumber` accepts too. A constant, as `makeIsAccumulatedNumber`.
ASTPtr makeIsDecimal(const ASTPtr & value)
{
    return makeASTFunction(
        "match",
        makeASTFunction("toTypeName", value->clone()),
        makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*Decimal)"))));
}

/// The element `if(condition, 1, 2)` of the tuple of `first` and `second`: as `condition` is a
/// constant, the type of the result is the type of only one of them, unlike the one of `if`, which
/// needs a common type of both.
ASTPtr makeConstantChoice(ASTPtr condition, ASTPtr first, ASTPtr second)
{
    return makeASTFunction(
        "tupleElement",
        makeASTFunction("tuple", std::move(first), std::move(second)),
        makeASTFunction("if", std::move(condition), makeLiteral(Field(UInt64(1))), makeLiteral(Field(UInt64(2)))));
}

/** The value a numeric accumulator is applied to: `value` itself if it is a number, see
  * `makeIsAccumulatedNumber`, and `0` otherwise, which the condition of the accumulator skips. A
  * numeric aggregate function does not accept a string, and would accept a date, so it is never
  * applied to a value that is not a number.
  */
ASTPtr makeAccumulatedNumber(const ASTPtr & value)
{
    return makeConstantChoice(makeIsAccumulatedNumber(value), value->clone(), makeLiteral(Field(UInt64(0))));
}

/** The argument of a numeric accumulator. `makeIsAccumulatedNumber` tells a number by the type of
  * the value, which is a constant, while a `Dynamic` - the type of a field whose first value was
  * `null` - holds values of any type, a number in one document and a boolean or a string in another.
  * So a `Dynamic` is converted to a `Nullable(Float64)`, which is the number for a value that holds
  * a number and `NULL` - which the aggregate functions skip - for any other one, or `0` when
  * `zero_for_others` says so, which `$sum` adds up to `0` for a group without a number, as Mongo
  * does. Any other value is left as it is. The number is read through its text, which never throws.
  */
ASTPtr makeAccumulatorArgument(ASTPtr argument, bool zero_for_others)
{
    return withValue(std::move(argument), [zero_for_others](const ASTPtr & value)
    {
        auto holds_a_number = makeASTFunction(
            "match",
            makeRuntimeTypeName(value),
            makeLiteral(Field(String(R"(^(Nullable\(|LowCardinality\()*(U?Int\d+|B?Float\d+|Decimal\d*\(.*\))\)*$)"))));
        auto number = makeASTFunction("toFloat64OrNull", makeASTFunction("toString", value->clone()));
        auto other = zero_for_others ? makeASTFunction("toFloat64", makeLiteral(Field(UInt64(0)))) : makeNull();
        auto converted = makeASTFunction("if", std::move(holds_a_number), std::move(number), std::move(other));
        if (zero_for_others)
            converted = makeASTFunction("ifNull", std::move(converted), makeASTFunction("toFloat64", makeLiteral(Field(UInt64(0)))));
        /// A `Variant` holds values of several types too, see `makeRuntimeTypeName`.
        return makeConstantChoice(makeHasRuntimeType(value), std::move(converted), value->clone());
    });
}

/** `number`, widened to `Decimal256` with at least `scale` digits after the point if it is a
  * decimal, and to the type of `otherwise` - added as a zero - if it is not. `sum` accumulates a
  * `Decimal128` in a `Decimal128`, which wraps around without an error, while the sum of Mongo
  * decimals is a decimal floating point number of 34 significant digits, so it does not overflow:
  * the sum of `Decimal256` can not reach its bound for any count of `Decimal128` values.
  */
ASTPtr makeWidenedNumber(const ASTPtr & value, ASTPtr number, UInt64 scale, ASTPtr otherwise)
{
    auto widening = makeConstantChoice(
        makeIsDecimal(value),
        makeASTFunction("toDecimal256", makeLiteral(Field(UInt64(0))), makeLiteral(Field(scale))),
        std::move(otherwise));
    return makeASTFunction("plus", std::move(number), std::move(widening));
}

}

ASTPtr parseMongoAccumulator(const rapidjson::Value & value, const MongoGroupOrder & order)
{
    if (!value.IsObject() || value.MemberCount() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "An accumulator of '$group' must be a document holding one operator");

    const auto & member = *value.MemberBegin();
    auto name = stringView(member.name);

    /// The accumulators that ignore a `null`, as the aggregate functions they map onto do.
    static const UnorderedMapWithMemoryTracking<std::string_view, std::string> accumulators = {
        {"$min", "min"},
        {"$max", "max"},
    };

    /// The accumulators that keep a `null`, see `wrapIntoTuple`; the boolean says whether the
    /// result is an array.
    static const UnorderedMapWithMemoryTracking<std::string_view, std::pair<std::string, bool>> null_preserving_accumulators = {
        {"$first", {"any", false}},
        {"$last", {"anyLast", false}},
        {"$push", {"groupArray", true}},
        {"$addToSet", {"groupUniqArray", true}},
    };

    if (name == "$count")
        return makeASTFunction("count");

    /// The inputs of the accumulators are translated by `parseMarkingBoolean`: a comparison such as
    /// `{"$eq": ["$x", 1]}` answers a boolean in Mongo, which the numeric accumulators skip and the
    /// collecting ones keep as a boolean, while its ClickHouse translation is the `UInt8` `0` or `1`.

    if (name == "$firstN" || name == "$lastN")
    {
        auto input = parseMarkingBoolean(requireMember(member.value, "input", name));
        auto count = parseMongoAggregateExpression(requireMember(member.value, "n", name));

        if (!order.empty())
        {
            /// The first - or the last - N documents of the group in the order of the stream.
            auto ordered = makeOrderedGroupValues(std::move(input), order, name);
            if (name == "$firstN")
                return makeASTFunction("arraySlice", std::move(ordered), makeLiteral(Field(UInt64(1))), std::move(count));
            /// A negative offset counts from the end, and one that reaches past the beginning of
            /// the array yields the whole of it, which is what Mongo answers for a small group.
            return makeASTFunction("arraySlice", std::move(ordered), makeASTFunction("negate", std::move(count)));
        }

        /// `groupArray(N)(x)` keeps the first N values of the group and `groupArrayLast(N)(x)` the
        /// last ones; the count is a parameter of the aggregate function rather than an argument.
        auto function = makeASTFunction(name == "$firstN" ? "groupArray" : "groupArrayLast", wrapIntoTuple(std::move(input)));
        auto parameters = make_intrusive<ASTExpressionList>();
        parameters->children.push_back(std::move(count));
        function->parameters = parameters;
        function->children.push_back(std::move(parameters));
        return unwrapArrayFromTuples(std::move(function));
    }

    if (name == "$sum")
    {
        /// `{"$sum": 1}` counts the documents of the group. Counting is much cheaper than summing a
        /// constant, and it is by far the most common accumulator.
        auto argument = parseMarkingBoolean(member.value);
        if (const auto * literal = argument->as<ASTLiteral>(); literal && literal->value == Field(Int64(1)))
            return makeASTFunction("count");
        argument = makeAccumulatorArgument(std::move(argument), /* zero_for_others= */ true);
        /// A sum of integers that wraps around is an error, see `withIntegerOverflowCheck`, and a sum
        /// of decimals is accumulated wide enough not to, see `makeWidenedNumber`. `sum` accumulates
        /// a 128 or 256-bit integer - and a `Decimal256` - in its own type, which wraps around
        /// without an error, so the sum of the absolute values is given for them to be checked too.
        auto is_number = makeIsAccumulatedNumber(argument);
        auto number = makeAccumulatedNumber(argument);
        auto approximate = makeASTFunction("sumIf", makeASTFunction("toFloat64", number->clone()), is_number->clone());
        auto magnitude
            = makeASTFunction("sumIf", makeASTFunction("abs", makeASTFunction("toFloat64", number->clone())), is_number->clone());
        auto widened = makeWidenedNumber(argument, number, 0, makeLiteral(Field(UInt64(0))));
        /// The check refers to the sums several times, so each of them is computed once.
        return withValues(
            {makeASTFunction("sumIf", std::move(widened), std::move(is_number)), std::move(approximate), std::move(magnitude)},
            [](const ASTs & sums) { return withIntegerOverflowCheck(sums[0], sums[1], sums[2]); });
    }

    /** `$first`, `$last` and `$push` read the documents of the group in the order of the stream,
      * so when a `$sort` established one they are lowered through its keys: the first document of
      * an ascending order is the one with the smallest key, and the last one the largest.
      * `$addToSet` is a set, whose order Mongo leaves undefined, and the remaining accumulators do
      * not depend on the order at all.
      */
    if (!order.empty() && (name == "$first" || name == "$last" || name == "$push"))
    {
        auto input = parseMarkingBoolean(member.value);
        auto ordered = makeOrderedGroupValues(std::move(input), order, name);
        if (name == "$push")
            return ordered;

        /** The first or the last of the values in the order of the stream. `argMin` and `argMax` of
          * the sort key would be cheaper, but they cannot tell apart the documents with equal keys,
          * such as the elements a `$unwind` made of one document, whose order is the order of the
          * stream too, see `makeOrderedGroupValues`. A group is never empty.
          */
        return makeASTFunction("arrayElement", std::move(ordered), makeLiteral(Field(name == "$first" ? Int64(1) : Int64(-1))));
    }

    /// `stddevSamp` is `NaN` for a single value, while Mongo's `$stdDevSamp` is `null` for a sample
    /// of fewer than two values. The value is an argument of an aggregate function, which cannot
    /// nest, so the copy does not compound.
    if (name == "$stdDevSamp")
    {
        auto input = makeAccumulatorArgument(parseMarkingBoolean(member.value), /* zero_for_others= */ false);
        auto is_number = makeIsAccumulatedNumber(input);
        auto sampled = makeAccumulatedNumber(input);
        auto counted = makeASTFunction("countIf", sampled->clone(), is_number->clone());
        return makeASTFunction(
            "if",
            makeASTFunction("greater", std::move(counted), makeLiteral(Field(UInt64(1)))),
            makeASTFunction("stddevSampIf", sampled, std::move(is_number)),
            makeNull());
    }

    /// `$avg` and `$stdDevPop` of a group without a number are `null`, see `makeIsAccumulatedNumber`.
    if (name == "$stdDevPop")
    {
        auto input = makeAccumulatorArgument(parseMarkingBoolean(member.value), /* zero_for_others= */ false);
        auto is_number = makeIsAccumulatedNumber(input);
        return makeASTFunction("stddevPopOrNullIf", makeAccumulatedNumber(input), std::move(is_number));
    }

    /** The average of Mongo is a decimal when the values are decimals, while `avg` is a `Float64`
      * that keeps only 16 significant digits of a decimal. So it is the sum divided by the count of
      * the values, accumulated as a `Float64` for numbers of other types, as `avg` does, and as a
      * `Decimal256` with at least 20 digits after the point for decimals, see `makeWidenedNumber`.
      * The count of a group without a number is zero, which makes the average `null`.
      */
    if (name == "$avg")
    {
        auto input = makeAccumulatorArgument(parseMarkingBoolean(member.value), /* zero_for_others= */ false);
        auto is_number = makeIsAccumulatedNumber(input);
        auto number = makeAccumulatedNumber(input);
        auto count = makeASTFunction("countIf", number->clone(), is_number->clone());
        auto widened = makeWidenedNumber(input, number, 20, makeASTFunction("toFloat64", makeLiteral(Field(UInt64(0)))));
        return makeASTFunction(
            "divide",
            makeASTFunction("sumIf", std::move(widened), std::move(is_number)),
            makeASTFunction("nullIf", std::move(count), makeLiteral(Field(UInt64(0)))));
    }

    if (auto it = accumulators.find(name); it != accumulators.end())
        return makeASTFunction(it->second, parseMarkingBoolean(member.value));

    if (auto it = null_preserving_accumulators.find(name); it != null_preserving_accumulators.end())
    {
        const auto & [function, returns_array] = it->second;
        auto input = parseMarkingBoolean(member.value);
        /// The values of a set are distinct by value as Mongo compares numbers, also when they are
        /// held by a `Dynamic`, see `makeCanonicalDynamicNumber`.
        if (name == "$addToSet")
            input = makeValueWithCanonicalNumber(input);
        auto aggregated = makeASTFunction(function, wrapIntoTuple(std::move(input)));
        return returns_array ? unwrapArrayFromTuples(std::move(aggregated)) : unwrapFromTuple(std::move(aggregated));
    }

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The accumulator '{}' is not supported", name);
}

void expandMongoProjectedField(const std::string & name, const rapidjson::Value & value, VectorWithMemoryTracking<MongoProjectedField> & result)
{
    if (name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field name of a projection must not be empty");

    if (value.IsObject() && value.MemberCount() >= 1 && !tryParseMongoConstant(value))
    {
        auto first_member_name = stringView(value.MemberBegin()->name);

        if (first_member_name == "$regexFind" && value.MemberCount() == 1)
        {
            const auto & argument = value.MemberBegin()->value;
            auto input = parseMongoAggregateExpression(requireMember(argument, "input", "$regexFind"));
            auto pattern = makeLiteral(Field(parseRegularExpressionField(argument, "$regexFind")));

            /// Mongo returns null when the regular expression does not match, and the pipelines rely
            /// on that to fall back to another value, so every field is guarded by the match.
            auto matched = makeASTFunction("match", input, pattern);
            auto whole_match = makeASTFunction("regexpExtract", input, pattern, makeLiteral(Field(UInt64(0))));

            result.push_back({name + ".match", makeASTFunction("if", matched, whole_match, makeNull())});
            /// The index of the match is the number of code points before it. The text before the
            /// match is what the shortest prefix captures in front of the pattern: the leftmost
            /// match is the one the shortest prefix leaves.
            auto prefix_pattern = makeLiteral(Field("^((?s:.*?))(?:" + pattern->as<ASTLiteral &>().value.safeGet<String>() + ")"));
            result.push_back(
                {name + ".idx",
                 makeASTFunction(
                     "if",
                     matched->clone(),
                     makeASTFunction(
                         "toInt32",
                         makeASTFunction(
                             "lengthUTF8", makeASTFunction("regexpExtract", input->clone(), std::move(prefix_pattern), makeLiteral(Field(UInt64(1)))))),
                     makeNull())});
            /// `extractGroups` rejects a pattern without groups, while Mongo's `captures` is then empty.
            const re2::RE2 compiled(pattern->as<ASTLiteral &>().value.safeGet<String>(), re2::RE2::Quiet);
            ASTPtr captures;
            if (compiled.ok() && compiled.NumberOfCapturingGroups() == 0)
                captures = makeASTFunction("CAST", makeASTFunction("array"), makeLiteral(Field(String("Array(String)"))));
            else
                captures = makeASTFunction("extractGroups", input->clone(), pattern->clone());
            result.push_back({name + ".captures", makeASTFunction("if", matched->clone(), std::move(captures), makeNull())});
            return;
        }

        if (!first_member_name.starts_with("$"))
        {
            /// A nested document becomes one column per leaf, which is how the dialect maps a nested
            /// field of a document onto a column.
            for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
                expandMongoProjectedField(name + "." + std::string(stringView(it->name)), it->value, result);
            return;
        }
    }

    result.push_back({name, parseMongoAggregateOutput(value)});
}

}

}
