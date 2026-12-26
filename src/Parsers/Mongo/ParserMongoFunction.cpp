#include <Parsers/Mongo/ParserMongoFunction.h>
#include <memory>

#include <Core/Field.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST_fwd.h>

#include <Parsers/ASTAssignment.h>
#include <Parsers/Mongo/MongoConstants.h>
#include <Parsers/Mongo/ParserMongoAggregateExpression.h>
#include <Parsers/Mongo/ParserMongoQuery.h>
#include <Parsers/Mongo/Utils.h>
#include <Parsers/ASTExpressionList.h>

#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <map>
#include <string_view>
#include <unordered_map>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int NOT_IMPLEMENTED;
}

namespace Mongo
{

namespace
{

std::string_view stringView(const rapidjson::Value & value)
{
    return {value.GetString(), value.GetStringLength()};
}

/// True for a JSON number and for the Extended JSON wrapper of one. `tryParseMongoConstant` also
/// reads booleans, strings, dates and so on, which an operator that takes a number must not accept:
/// `{"$size": true}` would otherwise compare the length with `true`, that is, with one.
bool isNumericConstant(const rapidjson::Value & value)
{
    if (value.IsNumber())
        return true;
    if (!value.IsObject() || value.MemberCount() != 1)
        return false;
    auto wrapper = stringView(value.MemberBegin()->name);
    return wrapper == "$numberInt" || wrapper == "$numberLong" || wrapper == "$numberDouble" || wrapper == "$numberDecimal";
}

/// True when every member of the document belongs to a regular expression, so that translating it
/// into a single match does not drop a sibling operator.
bool isOnlyRegularExpression(const rapidjson::Value & value)
{
    for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
    {
        auto name = stringView(it->name);
        if (name != "$regex" && name != "$options" && name != "$regularExpression")
            return false;
    }
    return true;
}

/** The condition of `{<field>: <constant>}` and `{<field>: {"$eq": <constant>}}`. Mongo's
  * equality is also its canonical array membership test: both forms match a document whose
  * field is the constant and one whose field is an array holding it. The type of the column
  * is not known when this is lowered, so one expression has to fit both shapes, the same way
  * `$in` handles it: wrapping the field into an array and flattening turns a scalar field
  * into the one element array of itself and leaves an array field as its elements, and `has`
  * is the membership test over them. The whole-array match - `{tags: ["red", "blue"]}` - is
  * not covered, because an array is not a constant here; and a field of nested arrays is
  * flattened through every level rather than one.
  */
ASTPtr makeEqualityCondition(const std::string & field, ASTPtr constant, ConstantCategory category)
{
    /// `has` on a `Dynamic` compares the types too, so a number is looked for in each of the
    /// types a `Dynamic` stores numbers of (see `makeNumericConstantRepresentations`).
    auto representations = makeNumericConstantRepresentations(field, constant);
    auto conditions = makeASTFunction("or");
    for (auto & representation : representations)
    {
        if (!representation)
            continue;
        auto field_elements = makeASTFunction("flatten", makeASTFunction("array", make_intrusive<ASTIdentifier>(field)));
        conditions->arguments->children.push_back(makeASTFunction("has", std::move(field_elements), std::move(representation)));
    }
    ASTPtr condition = conditions->arguments->children.size() == 1 ? conditions->arguments->children.front() : conditions;
    /// A field whose elements are `Dynamic` may hold a number of any type, also a decimal, or an array.
    if (category != ConstantCategory::Other)
        condition = makeMongoDynamicFieldMembership(field, {constant}, category == ConstantCategory::Number, std::move(condition));
    return withTypeBracket(field, category, std::move(condition));
}

/** The condition of a regular expression on a field. Mongo applies it element wise on an array
  * field, the same way `$eq` and `$in` are applied (see `makeEqualityCondition`): the field is
  * normalized to the array of its elements and every one of them is tested. A scalar field
  * becomes the one element array of itself, so it keeps the plain match. A field of nested
  * arrays is flattened through every level rather than one.
  *
  * As in Mongo, an element that is not a string - a number, a boolean, a date - does not match,
  * instead of failing the query: `match` only accepts a string, so the element is converted with
  * `toString`, which analyzes for every type, and the match is guarded by the type of the element,
  * a constant for a typed column and the type of the value in each row for a `Dynamic`.
  *
  * The type of a `Dynamic` field is `Dynamic` whatever it holds, so `flatten` does not see an array
  * it holds, and that array is tested by the elements of it, which `makeMongoDynamicFieldElements`
  * makes, the same way `$eq` and `$in` test them.
  */
ASTPtr makeRegularExpressionCondition(const std::string & field, const String & pattern)
{
    const std::string element = "__mongo_regexp_element";
    auto make_lambda = [&]
    {
        return makeASTFunction(
            "lambda",
            makeASTFunction("tuple", make_intrusive<ASTIdentifier>(element)),
            makeASTFunction(
                "and",
                makeIsRuntimeString(make_intrusive<ASTIdentifier>(element)),
                makeASTFunction(
                    "match",
                    makeASTFunction("toString", make_intrusive<ASTIdentifier>(element)),
                    make_intrusive<ASTLiteral>(Field(pattern)))));
    };
    auto field_elements = makeASTFunction("flatten", makeASTFunction("array", make_intrusive<ASTIdentifier>(field)));
    auto is_dynamic = makeASTFunction(
        "startsWith",
        makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(field)),
        make_intrusive<ASTLiteral>(Field(String("Dynamic"))));
    return makeASTFunction(
        "if",
        std::move(is_dynamic),
        makeASTFunction("arrayExists", make_lambda(), makeMongoDynamicFieldElements(field)),
        makeASTFunction("arrayExists", make_lambda(), std::move(field_elements)));
}

/** One `<field>: {<operator>: <argument>}` condition of a filter.
  *
  * `document` is the whole operator document, which `$regex` needs because its `$options` are a
  * sibling member rather than part of its own argument.
  */
ASTPtr parseFieldOperator(
    const std::string & field,
    std::string_view name,
    const rapidjson::Value & argument,
    const rapidjson::Value & document,
    const std::shared_ptr<QueryMetadata> & metadata)
{
    static const UnorderedMapWithMemoryTracking<std::string_view, std::string> comparisons = {
        {"$eq", "equals"},
        {"$ne", "notEquals"},
        {"$lt", "less"},
        {"$lte", "lessOrEquals"},
        {"$gt", "greater"},
        {"$gte", "greaterOrEquals"},
    };

    auto identifier = [&] { return make_intrusive<ASTIdentifier>(field); };

    if (auto it = comparisons.find(name); it != comparisons.end())
    {
        auto constant = tryParseMongoConstant(argument);
        if (!constant)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '{}' must be a constant", name);
        /// Mongo's equality is also its array membership test (see `makeEqualityCondition`).
        auto category = constantCategory(argument);
        /** To a Mongo query, `null` is equal to itself and to a missing field, and the range
          * operators keep to the type bracket of `null`, which holds nothing else: `$lte` and `$gte`
          * select what `$eq` selects, and `$lt` and `$gt` select nothing. A comparison with a `NULL`
          * in ClickHouse is `NULL`, which would select nothing for all four.
          */
        if (argument.IsNull() && name != "$eq" && name != "$ne")
        {
            if (name == "$lte" || name == "$gte")
                return makeEqualityCondition(field, constant, category);
            return make_intrusive<ASTLiteral>(Field(false));
        }
        if (name == "$eq")
            return makeEqualityCondition(field, constant, category);
        if (name == "$ne")
            return makeASTFunction("not", makeEqualityCondition(field, constant, category));
        return withTypeBracket(field, category, makeASTFunction(it->second, identifier(), constant));
    }

    if (name == "$regex" || name == "$regularExpression")
    {
        auto pattern = tryParseMongoRegularExpression(document);
        if (!pattern)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read the regular expression of '{}'", name);
        return makeRegularExpressionCondition(field, *pattern);
    }

    if (name == "$in" || name == "$nin")
    {
        if (!argument.IsArray())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '{}' must be an array", name);

        /// The candidates are grouped by their type category, and each group is bracketed on its own
        /// (see `withTypeBracket`): `[true, 1]` matches a boolean `true` and a number `1`.
        /// A number is also looked for in each of the types a `Dynamic` stores numbers of (see
        /// `makeNumericConstantRepresentations`), each of them in an array of its own, so that the
        /// common type of the array does not convert them back into one type. Those two arrays are
        /// converted as a whole (`makeNumericArrayRepresentation`), not element by element.
        MapWithMemoryTracking<ConstantCategory, std::array<ASTs, 3>> elements;
        /// The candidates of each category as they are, for a field whose elements are `Dynamic`
        /// (see `makeMongoDynamicFieldMembership`).
        MapWithMemoryTracking<ConstantCategory, ASTs> dynamic_candidates;
        for (const auto & element : argument.GetArray())
        {
            auto constant = tryParseMongoConstant(element);
            if (!constant)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only constants are supported in the array of '{}'", name);
            dynamic_candidates[constantCategory(element)].push_back(constant->clone());
            auto & category_elements = elements[constantCategory(element)];
            auto representations = makeNumericConstantRepresentations(field, constant);
            for (size_t i = 0; i < representations.size(); ++i)
                if (representations[i])
                    category_elements[i].push_back(i == 0 ? std::move(representations[i]) : constant->clone());
        }

        static constexpr std::array<const char *, 3> dynamic_types = {nullptr, "Int64", "Float64"};
        MapWithMemoryTracking<ConstantCategory, std::array<ASTPtr, 3>> arrays;
        for (auto & [category, category_elements] : elements)
        {
            auto & category_arrays = arrays[category];
            for (size_t i = 0; i < category_elements.size(); ++i)
            {
                if (category_elements[i].empty())
                    continue;
                if (i == 0)
                {
                    category_arrays[i] = makeASTFunction("array");
                    category_arrays[i]->as<ASTFunction &>().arguments->children = std::move(category_elements[i]);
                }
                else
                    category_arrays[i] = makeNumericArrayRepresentation(field, std::move(category_elements[i]), dynamic_types[i]);
            }
        }

        /** Mongo applies `$in` to an array field element wise: the document matches when any
          * element of the array is among the candidates. The type of the column is not known
          * here, so one expression has to fit both shapes: wrapping the field into an array and
          * flattening turns a scalar into the one element array of itself and leaves an array
          * field as its elements, and `hasAny` is the membership test over them. What this does
          * not cover is the whole-array match - a candidate that is itself an array - because the
          * candidates are constants; and a field of nested arrays is flattened through every
          * level rather than one.
          */
        ASTPtr condition;
        if (arrays.empty())
            condition = make_intrusive<ASTLiteral>(Field(false));
        else
        {
            auto conditions = makeASTFunction("or");
            for (auto & [category, category_arrays] : arrays)
            {
                auto category_conditions = makeASTFunction("or");
                for (auto & array : category_arrays)
                {
                    if (!array)
                        continue;
                    auto field_elements = makeASTFunction("flatten", makeASTFunction("array", identifier()));
                    category_conditions->arguments->children.push_back(makeASTFunction("hasAny", std::move(array), std::move(field_elements)));
                }
                ASTPtr category_condition = category_conditions->arguments->children.size() == 1
                    ? category_conditions->arguments->children.front()
                    : category_conditions;
                if (category != ConstantCategory::Other)
                    category_condition = makeMongoDynamicFieldMembership(
                        field, dynamic_candidates.at(category), category == ConstantCategory::Number, std::move(category_condition));
                conditions->arguments->children.push_back(withTypeBracket(field, category, std::move(category_condition)));
            }
            condition = conditions->arguments->children.size() == 1 ? conditions->arguments->children.front() : conditions;
        }
        return name == "$in" ? condition : makeASTFunction("not", condition);
    }

    if (name == "$not")
    {
        /** Mongo takes only a document of operators or a regular expression as the argument of
          * `$not`, and rejects a constant, which the general field parser below would take as an
          * equality: `{"x": {"$not": 1}}` would match every document whose `x` is not `1`. A
          * constant written in Extended JSON, such as `{"$numberLong": "1"}`, is a document of a
          * single `$` member, so it is checked for separately.
          */
        bool is_operator_document = argument.IsObject() && argument.MemberCount() != 0;
        if (is_operator_document && !isOnlyRegularExpression(argument))
        {
            for (auto it = argument.MemberBegin(); it != argument.MemberEnd(); ++it)
                if (!stringView(it->name).starts_with('$'))
                    is_operator_document = false;
            if (is_operator_document && tryParseMongoConstant(argument))
                is_operator_document = false;
        }
        if (!is_operator_document)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The argument of '$not' must be a document of operators or a regular expression");

        ASTPtr negated;
        if (!MongoIdentityFunction(copyValue(argument, metadata->getAllocator()), metadata, field).parseImpl(negated))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot translate the argument of '$not'");
        /// A predicate on a `NULL` field is `NULL`, which does not match, and neither must its
        /// negation be `NULL`: in Mongo a document that does not match the predicate matches `$not`.
        return makeASTFunction("not", makeASTFunction("ifNull", negated, make_intrusive<ASTLiteral>(Field(false))));
    }

    if (name == "$exists")
    {
        if (!argument.IsBool())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$exists' must be a boolean");
        /** A ClickHouse table has a fixed set of columns, so a field either is a column of it or
          * the query does not resolve at all. What a document can still leave out is the value, and
          * that is a `NULL`: a field is present when the column is not null, which for a column
          * that is not `Nullable` is always.
          */
        return makeASTFunction(argument.GetBool() ? "isNotNull" : "isNull", make_intrusive<ASTIdentifier>(field));
    }

    if (name == "$mod")
    {
        if (!argument.IsArray() || argument.Size() != 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$mod' must be an array of a divisor and a remainder");
        /// Mongo truncates the divisor and the remainder towards zero to 64-bit integers, and
        /// rejects a value that is not a number, not finite or out of the range of `Int64`.
        const auto to_integer = [](const rapidjson::Value & value, const char * what) -> Int64
        {
            auto constant = tryParseMongoConstant(value);
            const auto * literal = constant ? constant->as<ASTLiteral>() : nullptr;
            if (literal && literal->value.getType() == Field::Types::Int64)
                return literal->value.safeGet<Int64>();
            if (literal && literal->value.getType() == Field::Types::UInt64
                && literal->value.safeGet<UInt64>() <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                return static_cast<Int64>(literal->value.safeGet<UInt64>());
            if (literal && literal->value.getType() == Field::Types::Float64)
            {
                double truncated = std::trunc(literal->value.safeGet<Float64>());
                /// `2^63` is the first double out of the range, and `-2^63` the last one in it.
                if (std::isfinite(truncated) && truncated >= -0x1p63 && truncated < 0x1p63)
                    return static_cast<Int64>(truncated);
            }
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The {} of '$mod' must be a finite number in the range of a 64-bit integer", what);
        };
        Int64 divisor = to_integer(argument[0], "divisor");
        Int64 remainder = to_integer(argument[1], "remainder");
        if (divisor == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The divisor of '$mod' must not be zero");

        /** Only a number matches, truncated towards zero as well: a fractional field is not a match
          * by a fractional remainder, a string that `accurateCastOrNull` would parse does not match
          * at all, nor does a boolean. A value out of the range of `Int64` - a float, a `UInt64` -
          * becomes `NULL`, which does not match either. The type is a constant (see `toTypeName`).
          */
        const String number_type = R"(^(Nullable\(|LowCardinality\()*(U?Int\d+|B?Float\d+|Decimal\d*\(.*\))\)*$)";
        auto is_number = makeASTFunction(
            "match", makeASTFunction("toTypeName", identifier()), make_intrusive<ASTLiteral>(Field(number_type)));
        auto static_value = makeASTFunction(
            "if",
            std::move(is_number),
            makeASTFunction("accurateCastOrNull", makeASTFunction("trunc", identifier()), make_intrusive<ASTLiteral>(Field(String("Int64")))),
            make_intrusive<ASTLiteral>(Field()));
        /** The type of a `Dynamic` - a field whose first value was `null` - is the constant
          * `Dynamic`, while each of its values has a type of its own, so whether it is a number is
          * known in each row (see `dynamicType`). The other values are replaced with `NULL` before
          * `trunc`, which does not accept them. The cast to `Dynamic` is a no-op for a `Dynamic`, and
          * makes this branch analyze for the other types too, which the condition then drops.
          */
        auto dynamic = [&] { return makeASTFunction("CAST", identifier(), make_intrusive<ASTLiteral>(Field(String("Dynamic")))); };
        auto dynamic_number = makeASTFunction(
            "if",
            makeASTFunction("match", makeASTFunction("dynamicType", dynamic()), make_intrusive<ASTLiteral>(Field(number_type))),
            dynamic(),
            make_intrusive<ASTLiteral>(Field()));
        auto dynamic_value = makeASTFunction(
            "accurateCastOrNull", makeASTFunction("trunc", std::move(dynamic_number)), make_intrusive<ASTLiteral>(Field(String("Int64"))));
        auto value = makeASTFunction(
            "if",
            makeASTFunction("startsWith", makeASTFunction("toTypeName", identifier()), make_intrusive<ASTLiteral>(Field(String("Dynamic")))),
            std::move(dynamic_value),
            std::move(static_value));
        /// `Int64` divided by -1 is the one quotient that does not fit, and every remainder by -1 is zero.
        if (divisor == -1)
            divisor = 1;
        return makeASTFunction(
            "equals",
            makeASTFunction("modulo", std::move(value), make_intrusive<ASTLiteral>(Field(divisor))),
            make_intrusive<ASTLiteral>(Field(remainder)));
    }

    if (name == "$size")
    {
        auto size = isNumericConstant(argument) ? tryParseMongoConstant(argument) : nullptr;
        if (!size)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$size' must be a number");
        /** `$size` is defined on arrays only. A string also has a `length`, but to Mongo a
          * document whose field is not an array matches no `$size` at all, so the length test is
          * guarded by the type of the value, which for a `Dynamic` is the type it holds in the row
          * (see `makeIsRuntimeArray`). A column of a type that has no `length` (a number, for
          * instance) makes the query fail instead of matching nothing - a controlled rejection,
          * since the type is not known when this is lowered.
          */
        return makeASTFunction(
            "and", makeIsRuntimeArray(identifier()), makeASTFunction("equals", makeRuntimeArraySize(identifier()), size));
    }

    if (name == "$all")
    {
        if (!argument.IsArray())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$all' must be an array");
        /// `$all` of nothing matches no document at all, while `hasAll` of an empty array holds for
        /// every one of them.
        if (argument.Empty())
            return make_intrusive<ASTLiteral>(Field(UInt64(0)));
        /// Every element is tested the way `$eq` tests it, with its own type bracket: `hasAll` would
        /// compare a boolean with a number by value, so `[1]` would match an array holding `true`.
        ASTs conditions;
        for (const auto & element : argument.GetArray())
        {
            auto constant = tryParseMongoConstant(element);
            if (!constant)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only constants are supported in the array of '$all'");
            conditions.push_back(makeEqualityCondition(field, std::move(constant), constantCategory(element)));
        }
        if (conditions.size() == 1)
            return conditions.front();
        auto result = makeASTFunction("and");
        for (auto & condition : conditions)
            result->arguments->children.push_back(std::move(condition));
        return result;
    }

    if (name == "$elemMatch")
    {
        if (!argument.IsObject() || argument.MemberCount() == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$elemMatch' must be a non empty document");
        if (!stringView(argument.MemberBegin()->name).starts_with("$"))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED, "'$elemMatch' is only supported on an array of values, not on an array of documents");

        /// The element of the array is bound to a lambda parameter, and the operators of the
        /// document become the predicate applied to it.
        static constexpr auto element_name = "__mongo_element";
        ASTPtr predicate;
        if (!MongoIdentityFunction(copyValue(argument, metadata->getAllocator()), metadata, element_name).parseImpl(predicate))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot translate the argument of '$elemMatch'");

        auto parameters = makeASTFunction("tuple", make_intrusive<ASTIdentifier>(element_name));
        auto lambda = makeASTFunction("lambda", std::move(parameters), std::move(predicate));
        return makeASTFunction("arrayExists", std::move(lambda), identifier());
    }

    if (name.starts_with("$bits"))
    {
        /// The mask is a number, or the list of the bit positions that make it up.
        UInt64 mask = 0;
        if (argument.IsArray())
        {
            for (const auto & position : argument.GetArray())
            {
                /// A driver may send a whole number as a double, which names the same bit.
                if (!position.IsNumber() || position.GetDouble() < 0 || position.GetDouble() >= 64
                    || position.GetDouble() != std::floor(position.GetDouble()))
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS, "A bit position of '{}' must be a whole number between 0 and 63", name);
                mask |= UInt64(1) << static_cast<UInt64>(position.GetDouble());
            }
        }
        else if (argument.IsUint64())
            mask = argument.GetUint64();
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '{}' must be a bit mask or an array of bit positions", name);

        /** Mongo tests the bits of a number that is a signed 64-bit integer, also when it is stored
          * as a double, and no bit test matches another value: a fraction, a number out of that
          * range, or a boolean. So the field is converted to an `Int64`, which is `NULL` out of the
          * range, a fraction is excluded before, and a `Bool`, which `bitAnd` would take for the
          * number `1`, by the type of the field, which is a constant. The mask is compared as an
          * `Int64` as well, so that its 63rd bit is the sign of the field.
          */
        auto is_not_boolean = makeASTFunction(
            "not",
            makeASTFunction(
                "match",
                makeASTFunction("toTypeName", identifier()),
                make_intrusive<ASTLiteral>(Field(String("^((Nullable|LowCardinality)\\()*Bool\\)*$")))));
        auto is_whole = makeASTFunction("equals", identifier(), makeASTFunction("floor", identifier()));
        auto as_integer = makeASTFunction("accurateCastOrNull", identifier(), make_intrusive<ASTLiteral>(Field(String("Int64"))));
        const auto signed_mask = std::bit_cast<Int64>(mask);
        auto masked = makeASTFunction("bitAnd", std::move(as_integer), make_intrusive<ASTLiteral>(Field(signed_mask)));
        auto mask_literal = make_intrusive<ASTLiteral>(Field(signed_mask));
        auto zero = make_intrusive<ASTLiteral>(Field(Int64(0)));

        ASTPtr test;
        if (name == "$bitsAllSet")
            test = makeASTFunction("equals", masked, mask_literal);
        else if (name == "$bitsAnySet")
            test = makeASTFunction("notEquals", masked, zero);
        else if (name == "$bitsAllClear")
            test = makeASTFunction("equals", masked, zero);
        else if (name == "$bitsAnyClear")
            test = makeASTFunction("notEquals", masked, mask_literal);
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The filter operator '{}' is not supported", name);
        return makeASTFunction("and", std::move(is_not_boolean), std::move(is_whole), std::move(test));
    }

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The filter operator '{}' is not supported", name);
}

}

bool MongoIdentityFunction::parseImpl(ASTPtr & node)
{
    /// A regular expression matches the field against a pattern.
    if (data.IsObject() && isOnlyRegularExpression(data))
    {
        if (auto pattern = tryParseMongoRegularExpression(data))
        {
            node = makeRegularExpressionCondition(edge_name, *pattern);
            return true;
        }
    }

    /// A constant compares the field for equality - which in Mongo is also the array membership
    /// test, see `makeEqualityCondition`. It covers every scalar the insert path can create a
    /// column from, and the Extended JSON wrappers a Mongo driver sends for the types JSON
    /// cannot represent.
    if (auto constant = tryParseMongoConstant(data))
    {
        node = makeEqualityCondition(edge_name, constant, constantCategory(data));
        return true;
    }

    if (!data.IsObject())
        return false;

    /// Otherwise the document holds operators, and all of them have to hold at once: Mongo spells
    /// a range as `{"$gte": <from>, "$lte": <to>}`.
    ASTs conditions;
    for (auto it = data.MemberBegin(); it != data.MemberEnd(); ++it)
    {
        auto name = stringView(it->name);
        /// The options belong to the `$regex` of the same document.
        if (name == "$options")
            continue;
        conditions.push_back(parseFieldOperator(edge_name, name, it->value, data, metadata));
    }

    if (conditions.empty())
        return false;

    if (conditions.size() == 1)
    {
        node = conditions.front();
        return true;
    }

    auto result = makeASTFunction("and");
    for (auto & condition : conditions)
        result->arguments->children.push_back(std::move(condition));
    node = result;
    return true;
}

bool MongoExprFunction::parseImpl(ASTPtr & node)
{
    node = parseMongoAggregateCondition(data);
    return true;
}

bool IMongoLogicalFunction::parseImpl(ASTPtr & node)
{
    if (!data.IsArray())
    {
        return false;
    }

    if (data.Empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' must be a non empty array of filters", getFunctionName());

    ASTs child_trees;
    for (unsigned int i = 0; i < data.Size(); ++i)
    {
        auto parser = createParser(copyValue(data[i], metadata->getAllocator()), metadata, "");
        ASTPtr child_node;
        if (!parser->parseImpl(child_node))
        {
            return false;
        }
        if (!child_node)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The filter at the position {} of '{}' holds no condition", i, getFunctionName());
        child_trees.push_back(child_node);
    }

    if (child_trees.empty())
    {
        return false;
    }

    if (child_trees.size() == 1)
    {
        node = child_trees[0];
    }
    else
    {
        auto result = makeASTFunction(getFunctionAlias());
        for (const auto & elem : child_trees)
        {
            result->arguments->children.push_back(elem);
        }
        node = result;
    }

    /// A condition that is `NULL` does not match, so its negation matches, see `$not`.
    if (isNegated())
        node = makeASTFunction("not", makeASTFunction("ifNull", node, make_intrusive<ASTLiteral>(Field(false))));
    return true;
}

}

}
