#include <Parsers/Mongo/ParserMongoUpdateQuery.h>

#include <map>
#include <string_view>
#include <unordered_set>
#include <vector>

#include <fmt/format.h>
#include <rapidjson/document.h>

#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST_fwd.h>

#include <Parsers/Mongo/MongoConstants.h>
#include <Parsers/Mongo/ParserMongoAggregateExpression.h>
#include <Parsers/Mongo/ParserMongoFilter.h>
#include <Parsers/Mongo/ParserMongoQuery.h>
#include <Parsers/Mongo/Utils.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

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

ASTPtr makeAssignment(const std::string & column, ASTPtr expression)
{
    auto assignment = make_intrusive<ASTAssignment>();
    assignment->column_name = column;
    assignment->children.push_back(std::move(expression));
    return assignment;
}

/// A row always has a value for every column, so removing a field means writing the value an
/// insert that leaves the field out would have written: the default of the column type.
ASTPtr makeDefaultValue(const std::string & column)
{
    return makeASTFunction("defaultValueOfTypeName", makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(column)));
}

/** `$set` of a subdocument replaces the whole field, so the leaves of the field that the assigned
  * document does not name must go back to their defaults. The parser does not know these leaves,
  * so the assignment of the subdocument is followed by this marker, assigned to the path of the
  * field itself, and `expandMongoSubtreeAssignments` replaces it by the defaults of the other
  * leaves once the columns of the collection are known. The function does not exist, so a marker
  * that was not expanded cannot be executed by mistake.
  */
constexpr auto SUBTREE_REPLACEMENT_MARKER = "__mongoReplacedSubtree";

ASTPtr makeSubtreeReplacementMarker()
{
    return makeASTFunction(SUBTREE_REPLACEMENT_MARKER);
}

bool isSubtreeReplacementMarker(const ASTPtr & expression)
{
    const auto * function = expression->as<ASTFunction>();
    return function && function->name == SUBTREE_REPLACEMENT_MARKER;
}

/** The value an update operator writes. An update statement is data, not an aggregation pipeline:
  * the value of `{"$set": {"name": "$other"}}` is the string `$other` rather than a reference to
  * the column `other`, and `{"$inc": {"n": 1}}` adds the number one. So the value is a constant -
  * every scalar and the Extended JSON wrappers a driver sends for the types JSON cannot represent -
  * or an array of them; a document at the top level of a `$set` is a subdocument and names columns
  * (see `flattenAssignedDocument`).
  *
  * An embedded document that is a value rather than a set of paths - an element of an array, or
  * the document `$push` and `$addToSet` append - becomes a `JSON` value, which is the shape the
  * insert paths write into an `Array(JSON)` column. The arithmetic operators take no document:
  * `documents_are_values` keeps their error message about the value they do accept.
  */
ASTPtr parseUpdateValue(const rapidjson::Value & value, std::string_view operator_name, bool documents_are_values)
{
    if (value.IsArray())
    {
        auto array = makeASTFunction("array");
        for (const auto & element : value.GetArray())
            array->arguments->children.push_back(parseUpdateValue(element, operator_name, documents_are_values));
        return array;
    }
    if (auto constant = tryParseMongoConstant(value))
        return constant;
    if (documents_are_values && value.IsObject())
        return makeMongoJSONValue(value);
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "The value of '{}' must be a scalar, an array, or an Extended JSON wrapper of them",
        operator_name);
}

/** A subdocument assigned by `$set` becomes one assignment per leaf, with the dotted path as the
  * column name - the same mapping of a nested document onto columns the insert paths make, so
  * `{"$set": {"profile": {"name": "x"}}}` writes the column `profile.name`.
  */
void flattenAssignedDocument(const std::string & prefix, const rapidjson::Value & document, ASTs & assignments);

/// The values `$push` and `$addToSet` append, which `$each` turns into several of them.
ASTs parseAppendedValues(const rapidjson::Value & value, std::string_view operator_name)
{
    ASTs values;
    if (value.IsObject() && value.MemberCount() >= 1 && stringView(value.MemberBegin()->name) == "$each")
    {
        if (value.MemberCount() != 1)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only '$each' is supported as a modifier of '{}'", operator_name);
        const auto & each = value.MemberBegin()->value;
        if (!each.IsArray())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The '$each' of '{}' must be an array", operator_name);
        for (const auto & element : each.GetArray())
            values.push_back(parseUpdateValue(element, operator_name, /* documents_are_values = */ true));
        return values;
    }

    values.push_back(parseUpdateValue(value, operator_name, /* documents_are_values = */ true));
    return values;
}

/// A constant converted to the type of the column `column`, see `makeRepresentableConstant`.
ASTPtr checkedConstant(ASTPtr value, const std::string & column)
{
    return makeRepresentableConstant(
        std::move(value),
        makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(column)),
        fmt::format("The value assigned to the field '{}' cannot be represented exactly by the type of its column", column));
}

/** The operand of `$inc` and `$mul`, which Mongo requires to be a number - also in an Extended
  * JSON wrapper of one - rather than converting a string or a boolean to one, as the conversion to
  * the type of the column would.
  */
ASTPtr parseArithmeticOperand(const rapidjson::Value & value, std::string_view operator_name)
{
    if (constantCategory(value) != ConstantCategory::Number)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The operand of '{}' must be a number", operator_name);
    return parseUpdateValue(value, operator_name, /* documents_are_values = */ false);
}

/** The operand of `$inc` and `$mul` for the field `column`, see `parseArithmeticOperand`, converted
  * to the type of the column. Mongo rejects an arithmetic update of an existing field that is not a
  * number, while `plus` of a `Bool` and the operand converted to a `Bool` is a `Bool` again, so a
  * column of a type of another category than numbers is rejected as well, see
  * `makeFieldOfAnotherCategory`. The type is a constant, so the check folds when the mutation is
  * validated and no mutation is created.
  */
ASTPtr checkedArithmeticOperand(const rapidjson::Value & value, std::string_view operator_name, const std::string & column)
{
    const auto message = fmt::format("Cannot apply '{}' to the field '{}', which is not a number", operator_name, column);
    auto operand = checkedConstant(parseArithmeticOperand(value, operator_name), column);
    operand = withFoldedCheck(std::move(operand), makeFieldOfAnotherCategory(column, ConstantCategory::Number), message);

    /** A `Dynamic` field has the type of its value in each row: `plus` of a `Bool` it holds and the
      * operand is a number, and of a date it holds a later date. So the mutation throws in a row
      * where the field holds anything but a number or a `null` (a missing field, which `plus`
      * leaves a `null`), as it does for a string, which `plus` does not take. Only the rows are
      * known to tell, so it is not known before the mutation runs. For a column of any other type
      * the condition is a constant `false`.
      */
    auto field = make_intrusive<ASTIdentifier>(column);
    auto runtime_type = makeASTFunction(
        "dynamicType", makeASTFunction("CAST", field->clone(), make_intrusive<ASTLiteral>(Field(String("Dynamic")))));
    auto holds_other = makeASTFunction(
        "and",
        makeASTFunction("startsWith", makeASTFunction("toTypeName", field->clone()), make_intrusive<ASTLiteral>(Field(String("Dynamic")))),
        makeASTFunction(
            "not",
            makeASTFunction(
                "match",
                std::move(runtime_type),
                make_intrusive<ASTLiteral>(Field(String(R"(^(None|U?Int\d+|B?Float\d+|Decimal\d*\(.*\))$)"))))));
    auto guard = makeASTFunction("throwIf", std::move(holds_other), make_intrusive<ASTLiteral>(Field(message)));
    return makeASTFunction(
        "tupleElement", makeASTFunction("tuple", std::move(operand), std::move(guard)), make_intrusive<ASTLiteral>(Field(UInt64(1))));
}

/** The operand of `$min` and `$max`. Mongo compares values of different types in the BSON order,
  * where any number is less than any string, for example, so the value of a field of one type is
  * kept or replaced by an operand of another type depending on the types alone - and a field of a
  * column cannot take a value of another type at all. Instead of converting the operand to the type
  * of the column, which compares `"2"` with `5` as numbers, such an operand is rejected.
  */
ASTPtr parseComparedOperand(const rapidjson::Value & value, std::string_view operator_name, const std::string & column)
{
    auto operand = checkedConstant(parseUpdateValue(value, operator_name, /* documents_are_values = */ false), column);
    auto of_another_category = makeFieldOfAnotherCategory(column, constantCategory(value));
    if (!of_another_category)
        return operand;
    return withFoldedCheck(
        std::move(operand),
        std::move(of_another_category),
        fmt::format("The operand of '{}' for the field '{}' is of another type than the field", operator_name, column));
}

/** `$min` and `$max` compare in the BSON order, where `null` is less than any other value, so the
  * minimum with a `null` is `null` and the maximum is the other value. `least` and `greatest` treat
  * a `NULL` the way `least_greatest_legacy_null_behavior` says, so the `NULL` cases are explicit.
  */
ASTPtr makeBsonMinimum(const std::string & column, ASTPtr value)
{
    auto field = [&] { return make_intrusive<ASTIdentifier>(column); };
    return makeASTFunction(
        "if",
        makeASTFunction("or", makeASTFunction("isNull", field()), makeASTFunction("isNull", value->clone())),
        make_intrusive<ASTLiteral>(Field()),
        makeASTFunction("least", field(), value));
}

ASTPtr makeBsonMaximum(const std::string & column, ASTPtr value)
{
    auto field = [&] { return make_intrusive<ASTIdentifier>(column); };
    return makeASTFunction(
        "multiIf",
        makeASTFunction("isNull", field()),
        value->clone(),
        makeASTFunction("isNull", value->clone()),
        field(),
        makeASTFunction("greatest", field(), value));
}

void parseUpdateOperator(std::string_view name, const rapidjson::Value & argument, ASTs & assignments)
{
    if (!argument.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '{}' must be a document", name);

    for (auto it = argument.MemberBegin(); it != argument.MemberEnd(); ++it)
    {
        std::string column(stringView(it->name));
        /// An empty name is no column, and an `ASTIdentifier` cannot even hold it.
        if (column.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field name of the update operator '{}' must not be empty", name);
        auto field = [&] { return make_intrusive<ASTIdentifier>(column); };

        if (name == "$set")
        {
            /// A document that is not an Extended JSON wrapper holds fields of its own, and every
            /// one of them names a column.
            if (it->value.IsObject() && !tryParseMongoConstant(it->value))
            {
                flattenAssignedDocument(column, it->value, assignments);
                assignments.push_back(makeAssignment(column, makeSubtreeReplacementMarker()));
            }
            else
                assignments.push_back(
                    makeAssignment(column, checkedConstant(parseUpdateValue(it->value, name, /* documents_are_values = */ true), column)));
        }
        else if (name == "$unset")
            assignments.push_back(makeAssignment(column, makeDefaultValue(column)));
        /// The arithmetic operators take a number, so an embedded document is not a value they can
        /// write: they pass `documents_are_values = false` and keep the error message about what
        /// they do accept.
        /// The operand has to fit the column, see `checkedConstant`.
        else if (name == "$inc")
            assignments.push_back(
                makeAssignment(column, makeASTFunction("plus", field(), checkedArithmeticOperand(it->value, name, column))));
        else if (name == "$mul")
            assignments.push_back(
                makeAssignment(column, makeASTFunction("multiply", field(), checkedArithmeticOperand(it->value, name, column))));
        else if (name == "$min")
            assignments.push_back(makeAssignment(column, makeBsonMinimum(column, parseComparedOperand(it->value, name, column))));
        else if (name == "$max")
            assignments.push_back(makeAssignment(column, makeBsonMaximum(column, parseComparedOperand(it->value, name, column))));
        else if (name == "$currentDate")
        {
            /// The legal forms are `true` and `{"$type": "date"}`. `{"$type": "timestamp"}` asks
            /// for the BSON timestamp - an internal type with no counterpart here - so it is
            /// rejected as unsupported rather than silently written as a date, and everything
            /// else, such as `false`, is an error in Mongo as well.
            bool is_date = (it->value.IsBool() && it->value.GetBool())
                || (it->value.IsObject() && it->value.MemberCount() == 1
                    && stringView(it->value.MemberBegin()->name) == "$type"
                    && it->value.MemberBegin()->value.IsString()
                    && stringView(it->value.MemberBegin()->value) == "date");
            if (!is_date)
            {
                if (it->value.IsObject() && it->value.MemberCount() == 1
                    && stringView(it->value.MemberBegin()->name) == "$type"
                    && it->value.MemberBegin()->value.IsString()
                    && stringView(it->value.MemberBegin()->value) == "timestamp")
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The 'timestamp' type of '$currentDate' is not supported, only 'date' is");
                throw Exception(ErrorCodes::BAD_ARGUMENTS, R"(The argument of '$currentDate' must be true or {{"$type": "date"}})");
            }
            /// The mutation converts the value to the type of the column without a check, which would
            /// store the date as a number of seconds in a numeric column, so a column of a type of
            /// another category than dates is rejected while the mutation is validated.
            assignments.push_back(makeAssignment(
                column,
                withFoldedCheck(
                    makeASTFunction("now64", make_intrusive<ASTLiteral>(Field(UInt64(3)))),
                    makeFieldOfAnotherCategory(column, ConstantCategory::Date),
                    fmt::format("Cannot apply '$currentDate' to the field '{}', which is not a date", column))));
        }
        else if (name == "$rename")
        {
            /// A column cannot be renamed for one row only, so the value moves to the column of the
            /// new name and the old one goes back to its default, which is what a document without
            /// the field reads as.
            if (!it->value.IsString())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The new name of '$rename' must be a string");
            std::string renamed(stringView(it->value));
            if (renamed.empty() || column.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The source and the target field of '$rename' must be named");
            if (renamed == column)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The source and the target field of '$rename' must differ");
            assignments.push_back(makeAssignment(renamed, field()));
            assignments.push_back(makeAssignment(column, makeDefaultValue(column)));
        }
        else if (name == "$push" || name == "$addToSet")
        {
            auto values = makeASTFunction("array");
            for (auto & value : parseAppendedValues(it->value, name))
                values->arguments->children.push_back(std::move(value));
            ASTPtr appended = checkedConstant(std::move(values), column);
            /// `$addToSet` appends only what the array does not hold yet, and every value once.
            /// The array is referred to once per operator rather than once per value, so that the
            /// size of the expression is linear in the number of values.
            if (name == "$addToSet")
            {
                static constexpr auto element_name = "__mongo_element";
                auto absent = makeASTFunction("not", makeASTFunction("has", field(), make_intrusive<ASTIdentifier>(element_name)));
                auto lambda = makeASTFunction("lambda", makeASTFunction("tuple", make_intrusive<ASTIdentifier>(element_name)), std::move(absent));
                appended = makeASTFunction("arrayFilter", std::move(lambda), makeASTFunction("arrayDistinct", std::move(appended)));
            }
            assignments.push_back(makeAssignment(column, makeASTFunction("arrayConcat", field(), std::move(appended))));
        }
        else if (name == "$pop")
        {
            auto constant = tryParseMongoConstant(it->value);
            const auto * literal = constant ? constant->as<ASTLiteral>() : nullptr;
            if (!literal || literal->value.getType() != Field::Types::Int64
                || (literal->value.safeGet<Int64>() != 1 && literal->value.safeGet<Int64>() != -1))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$pop' must be 1 or -1");
            const bool from_the_end = literal->value.safeGet<Int64>() > 0;
            assignments.push_back(makeAssignment(column, makeASTFunction(from_the_end ? "arrayPopBack" : "arrayPopFront", field())));
        }
        else if (name == "$pull" || name == "$pullAll")
        {
            static constexpr auto element_name = "__mongo_element";
            auto element = make_intrusive<ASTIdentifier>(element_name);
            ASTPtr predicate;
            if (name == "$pull")
            {
                auto constant = tryParseMongoConstant(it->value);
                if (!constant)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only a constant is supported as the argument of '$pull'");
                /// A `null` matches the `null` elements only, and a value never matches a `null`
                /// element, so the comparison is the null-safe one: `notEquals` would be `NULL`
                /// - false for `arrayFilter` - for every element as soon as either side is `NULL`.
                /// A boolean never matches a number, nor the other way around, see `withTypeBracket`.
                /// The elements of an `Array(Dynamic)` field are compared with the value as numbers
                /// by value, see `makeMongoValuesNotDistinct`.
                predicate = makeASTFunction(
                    "not", withTypeBracket(column, constantCategory(it->value), makeMongoValuesNotDistinct(element, constant)));
            }
            else
            {
                if (!it->value.IsArray())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$pullAll' must be an array");
                /// The values are grouped by their type category, and each group is bracketed on its
                /// own, the way `$in` does it: `[true, 1]` removes a boolean `true` and a number `1`.
                MapWithMemoryTracking<ConstantCategory, ASTPtr> arrays;
                for (const auto & value : it->value.GetArray())
                {
                    auto constant = tryParseMongoConstant(value);
                    if (!constant)
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only constants are supported in the array of '$pullAll'");
                    auto & array = arrays[constantCategory(value)];
                    if (!array)
                        array = makeASTFunction("array");
                    array->as<ASTFunction &>().arguments->children.push_back(std::move(constant));
                }
                auto matches = makeASTFunction("or");
                for (auto & [category, array] : arrays)
                    matches->arguments->children.push_back(withTypeBracket(column, category, makeMongoArrayHas(array, element)));
                if (matches->arguments->children.empty())
                    predicate = make_intrusive<ASTLiteral>(Field(true));
                else if (matches->arguments->children.size() == 1)
                    predicate = makeASTFunction("not", matches->arguments->children.front());
                else
                    predicate = makeASTFunction("not", std::move(matches));
            }

            auto parameters = makeASTFunction("tuple", make_intrusive<ASTIdentifier>(element_name));
            auto lambda = makeASTFunction("lambda", std::move(parameters), std::move(predicate));
            assignments.push_back(makeAssignment(column, makeASTFunction("arrayFilter", std::move(lambda), field())));
        }
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The update operator '{}' is not supported", name);
    }
}

/** Two operators of the same statement that write the same field are a conflict in Mongo, and
  * a mutation can only assign a column once, so the field is named here rather than leaving
  * the generic complaint of `ALTER TABLE ... UPDATE` to explain it.
  */
void checkFieldsWrittenOnce(const ASTs & assignments)
{
    UnorderedSetWithMemoryTracking<std::string> written;
    for (const auto & assignment : assignments)
    {
        const auto & column = assignment->as<const ASTAssignment &>().column_name;
        if (!written.insert(column).second)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The update statement writes the field '{}' more than once", column);
    }
}

/// Whether `expression` is the default value of the column `column`, as `makeDefaultValue` builds it.
bool isDefaultValueOf(const ASTPtr & expression, const std::string & column)
{
    const auto * function = expression->as<ASTFunction>();
    if (!function || function->name != "defaultValueOfTypeName" || !function->arguments || function->arguments->children.size() != 1)
        return false;
    const auto * type_name = function->arguments->children[0]->as<ASTFunction>();
    if (!type_name || type_name->name != "toTypeName" || !type_name->arguments || type_name->arguments->children.size() != 1)
        return false;
    const auto * identifier = type_name->arguments->children[0]->as<ASTIdentifier>();
    return identifier && identifier->name() == column;
}

void flattenAssignedDocument(const std::string & prefix, const rapidjson::Value & document, ASTs & assignments)
{
    if (document.MemberCount() == 0)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot assign the empty document to the field '{}': a document is stored as one column per field, so an empty one names "
            "no column",
            prefix);

    for (auto it = document.MemberBegin(); it != document.MemberEnd(); ++it)
    {
        std::string name(stringView(it->name));
        if (name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field name of an assigned document must not be empty");
        /// A nested field is stored in a column named by its dotted path, so a dot in a name would
        /// make `{"a": {"b.c": 1}}` write the column of `{"a": {"b": {"c": 1}}}`. The insert of a
        /// document rejects such a name for the same reason, and a name that starts with `$` too.
        if (name.contains('.') || name.starts_with('$'))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "A field name of an assigned document must not contain a dot or start with '$': '{}' in the field '{}'",
                name,
                prefix);
        std::string path = prefix + "." + name;
        if (it->value.IsObject() && !tryParseMongoConstant(it->value))
            flattenAssignedDocument(path, it->value, assignments);
        else
            assignments.push_back(
                makeAssignment(path, checkedConstant(parseUpdateValue(it->value, "$set", /* documents_are_values = */ true), path)));
    }
}

}

ASTPtr parseMongoUpdateStatement(const rapidjson::Value & update)
{
    if (!update.IsObject() || update.MemberCount() == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "An update statement must be a non empty document of update operators");

    /// Every operator of the statement contributes to the same list of assignments, so a statement
    /// that both sets and increments is one `ALTER TABLE ... UPDATE` rather than two conditions.
    ASTs assignments;
    for (auto it = update.MemberBegin(); it != update.MemberEnd(); ++it)
    {
        auto name = stringView(it->name);
        if (!name.starts_with("$"))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Replacing a whole document is not supported; the update statement must hold update operators");
        parseUpdateOperator(name, it->value, assignments);
    }

    checkFieldsWrittenOnce(assignments);

    auto expression_list = make_intrusive<ASTExpressionList>();
    for (auto & assignment : assignments)
        expression_list->children.push_back(std::move(assignment));
    return expression_list;
}

namespace
{

/** The value of the source field `source` moved to the field `target` by `$rename`. The conversion to
  * the type of the target column is not checked while the mutation runs - an `Int64` would wrap
  * around in an `Int32` - and the source is reset to its default by the same mutation, so a value
  * that does not survive the move would be lost. The move is only allowed when the type of the
  * target holds every value of the type of the source: when it is the common type of both, which
  * the type of an array of the two is of, and when no boolean becomes a number or the other way
  * around, see `makeMongoCategoriesConvertBoolean`, and no document loses the names of its fields,
  * see `makeMongoTupleNamesDiffer`: the common type of `Tuple(x Int32)` and `Tuple(Int64)` is the
  * unnamed tuple, which is an array, and no date changes its instant, see `makeMongoDatesShift`. The
  * type names are constants, so the check fails
  * while the mutation is validated, before it is submitted.
  */
ASTPtr makeRenamedValue(const std::string & source, const std::string & target)
{
    auto common_type = makeASTFunction(
        "toTypeName", makeASTFunction("array", make_intrusive<ASTIdentifier>(source), make_intrusive<ASTIdentifier>(target)));
    auto target_array_type = makeASTFunction(
        "concat",
        make_intrusive<ASTLiteral>(Field(String("Array("))),
        makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(target)),
        make_intrusive<ASTLiteral>(Field(String(")"))));
    /// The common type of a `Bool` and a number is the number, so a boolean is checked for separately.
    auto type_category = [](const std::string & column)
    { return makeMongoTypeCategory(makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(column))); };
    return withFoldedCheck(
        make_intrusive<ASTIdentifier>(source),
        makeASTFunction(
            "or",
            makeASTFunction("notEquals", std::move(common_type), std::move(target_array_type)),
            makeMongoCategoriesConvertBoolean(type_category(source), type_category(target)),
            makeMongoTupleNamesDiffer(
                makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(source)),
                makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(target))),
            makeMongoDatesShift(
                makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(source)),
                makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(target)))),
        fmt::format("'$rename' cannot move the field '{}' to the field '{}', whose type does not hold every value of its type", source, target));
}

/** Whether the field `column` is present in a row. A row has a value for every column, and a field
  * that a document does not have - or that `$unset` removed - holds the default of the column type
  * (see `makeDefaultValue`), so the field is present when its value is not that default. `has`
  * compares `NULL` with `NULL` as equal, unlike `equals`, so a `NULL` of a `Nullable` column, its
  * default, is not present and any other value is.
  */
ASTPtr makeIsPresent(const std::string & column)
{
    return makeASTFunction(
        "not", makeASTFunction("has", makeASTFunction("array", makeDefaultValue(column)), make_intrusive<ASTIdentifier>(column)));
}

/** The value `$rename` writes to the field `target` in a row: Mongo leaves a document whose source
  * field is missing unchanged, so the target is only overwritten when `present` holds. Without the
  * condition every matched row would lose the value of its target, also when it has no source.
  */
ASTPtr makeGuardedRenameValue(ASTPtr present, ASTPtr value, const std::string & target)
{
    return makeASTFunction("if", std::move(present), std::move(value), make_intrusive<ASTIdentifier>(target));
}

}

void expandMongoSubtreeAssignments(
    ASTPtr & ast, const std::vector<std::string> & columns, const std::function<void(const std::vector<std::string> &)> & check_columns) /// STYLE_CHECK_ALLOW_STD_CONTAINERS -- called from `Interpreters` with the columns of `getMongoCollectionColumns`
{
    auto * alter = ast ? ast->as<ASTAlterQuery>() : nullptr;
    if (!alter || !alter->command_list)
        return;

    const UnorderedSetWithMemoryTracking<std::string_view> column_set(columns.begin(), columns.end());
    /// The leaves of a path that is not a column itself, with the suffix that follows the path.
    auto leaves = [&](const std::string & path)
    {
        VectorWithMemoryTracking<std::string> suffixes;
        if (path.empty() || column_set.contains(path))
            return suffixes;
        const std::string prefix = path + ".";
        for (const auto & column : columns)
            if (column.starts_with(prefix))
                suffixes.push_back(column.substr(path.size()));
        return suffixes;
    };

    for (const auto & child : alter->command_list->children)
    {
        auto * command = child->as<ASTAlterCommand>();
        if (!command || command->type != ASTAlterCommand::UPDATE || !command->update_assignments)
            continue;

        bool expanded_any = false;
        ASTs expanded;

        /// The columns the statement writes explicitly, which `$set` of a subdocument assigns.
        UnorderedSetWithMemoryTracking<std::string> assigned;
        for (const auto & child_assignment : command->update_assignments->children)
        {
            const auto & assignment = child_assignment->as<const ASTAssignment &>();
            if (!isSubtreeReplacementMarker(assignment.children.at(0)))
                assigned.insert(assignment.column_name);
        }

        for (const auto & child_assignment : command->update_assignments->children)
        {
            const auto & assignment = child_assignment->as<const ASTAssignment &>();
            const auto & expression = assignment.children.at(0);

            /// `$set` of a subdocument: the leaves the assigned document does not name are reset.
            /// When the path is a column itself, the assigned leaves are not columns, and they are
            /// left for the caller to reject.
            if (isSubtreeReplacementMarker(expression))
            {
                for (const auto & suffix : leaves(assignment.column_name))
                {
                    const auto leaf = assignment.column_name + suffix;
                    if (!assigned.contains(leaf))
                        expanded.push_back(makeAssignment(leaf, makeDefaultValue(leaf)));
                }
                expanded_any = true;
                continue;
            }

            /// `$unset`, and the source of `$rename`, write the default of the field.
            if (isDefaultValueOf(expression, assignment.column_name))
            {
                if (auto suffixes = leaves(assignment.column_name); !suffixes.empty())
                {
                    for (const auto & suffix : suffixes)
                        expanded.push_back(makeAssignment(assignment.column_name + suffix, makeDefaultValue(assignment.column_name + suffix)));
                    expanded_any = true;
                    continue;
                }
            }
            /// The target of `$rename` is the only assignment whose value is a bare field. The
            /// renamed field replaces the target as a whole, as `$set` of a subdocument does, so the
            /// leaves of the target that the source does not have go back to their defaults.
            else if (const auto * source = expression->as<ASTIdentifier>())
            {
                if (auto suffixes = leaves(source->name()); !suffixes.empty())
                {
                    /// The subdocument is present when any of its leaves is, and then it replaces
                    /// the whole target: a leaf the source does not have is reset in the target too.
                    ASTPtr present;
                    if (suffixes.size() == 1)
                        present = makeIsPresent(source->name() + suffixes.front());
                    else
                    {
                        present = makeASTFunction("or");
                        for (const auto & suffix : suffixes)
                            present->as<ASTFunction &>().arguments->children.push_back(makeIsPresent(source->name() + suffix));
                    }
                    const UnorderedSetWithMemoryTracking<std::string> moved(suffixes.begin(), suffixes.end());
                    for (const auto & suffix : suffixes)
                    {
                        const auto leaf = assignment.column_name + suffix;
                        expanded.push_back(makeAssignment(
                            leaf, makeGuardedRenameValue(present->clone(), makeRenamedValue(source->name() + suffix, leaf), leaf)));
                    }
                    for (const auto & suffix : leaves(assignment.column_name))
                    {
                        if (moved.contains(suffix))
                            continue;
                        const auto leaf = assignment.column_name + suffix;
                        expanded.push_back(makeAssignment(leaf, makeGuardedRenameValue(present->clone(), makeDefaultValue(leaf), leaf)));
                    }
                    expanded_any = true;
                    continue;
                }
            }
            expanded.push_back(child_assignment);
        }

        /// The value moved by `$rename` of a field that is a column itself must fit the type of its
        /// target, see `makeRenamedValue`, and is only moved from a row that has the field.
        for (auto & assignment : expanded)
        {
            const auto & target = assignment->as<const ASTAssignment &>();
            if (const auto * source = target.children.at(0)->as<ASTIdentifier>())
            {
                assignment = makeAssignment(
                    target.column_name,
                    makeGuardedRenameValue(
                        makeIsPresent(source->name()), makeRenamedValue(source->name(), target.column_name), target.column_name));
                expanded_any = true;
            }
        }

        /// The columns are checked before the duplicates are reported, because the error about a
        /// duplicate names a leaf that the expansion may have found among the hidden columns.
        if (check_columns)
        {
            std::vector<std::string> written; /// STYLE_CHECK_ALLOW_STD_CONTAINERS -- passed to `check_columns`
            for (const auto & assignment : expanded)
                written.push_back(assignment->as<const ASTAssignment &>().column_name);
            check_columns(written);
        }

        if (!expanded_any)
            continue;

        /// A leaf can now be written twice, e.g. by `$unset` of `profile` and `$set` of `profile.name`.
        checkFieldsWrittenOnce(expanded);
        command->update_assignments->children.assign(expanded.begin(), expanded.end());
    }
}

bool ParserMongoUpdateQuery::parseImpl(ASTPtr & node)
{
    /// `updateMany` is parsed from an array of the filter, the update statement and optionally the
    /// options document.
    if (!data.IsArray() || data.Size() < 2 || data.Size() > 3)
        return false;

    /** The options are standard Mongo syntax, so they are an error of their own rather than the
      * generic one of a query that does not parse. None of them is implemented: `upsert: true`
      * would insert a document that is not written, and `arrayFilters`, `collation`, `hint` or
      * `let` would change which documents and elements are updated, so the only option accepted
      * is an `upsert` that is false - the same as the `update` command of the wire protocol.
      */
    if (data.Size() == 3)
    {
        const auto & options = data[2];
        if (!options.IsObject())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The options of 'updateMany' must be a document");
        for (auto it = options.MemberBegin(); it != options.MemberEnd(); ++it)
        {
            auto name = stringView(it->name);
            if (name == "upsert")
            {
                if (!it->value.IsBool())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'upsert' option of 'updateMany' must be a boolean");
                if (it->value.GetBool())
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The 'upsert: true' option of 'updateMany' is not supported");
            }
            else
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The option '{}' of 'updateMany' is not supported", name);
        }
    }

    auto command = make_intrusive<ASTAlterCommand>();
    command->type = ASTAlterCommand::UPDATE;

    auto filter_json = copyValue(data[0], metadata->getAllocator());

    ASTPtr where_condition;
    if (!ParserMongoFilter(std::move(filter_json), metadata, "").parseImpl(where_condition))
        return false;

    /// An empty filter updates every row, which `ALTER TABLE ... UPDATE` spells as `WHERE 1`.
    if (!where_condition)
        where_condition = make_intrusive<ASTLiteral>(Field(UInt64(1)));

    command->children.push_back(where_condition);
    command->predicate = where_condition.get();

    auto update_operation = parseMongoUpdateStatement(data[1]);
    command->children.push_back(update_operation);
    command->update_assignments = update_operation.get();

    /** The command is not a statement on its own, so it is wrapped into the `ALTER TABLE` that
      * names the collection. Only then is the result something an interface can execute directly,
      * which is what the dialect hands to `executeQuery`.
      */
    auto command_list = make_intrusive<ASTExpressionList>();
    command_list->children.push_back(std::move(command));

    auto update_query = make_intrusive<ASTAlterQuery>();
    update_query->alter_object = ASTAlterQuery::AlterObjectType::TABLE;
    update_query->set(update_query->command_list, command_list);
    update_query->set(update_query->table, make_intrusive<ASTIdentifier>(metadata->getCollectionName()));
    if (!metadata->getDatabaseName().empty())
        update_query->set(update_query->database, make_intrusive<ASTIdentifier>(metadata->getDatabaseName()));

    if (update_query->database)
        update_query->children.push_back(update_query->database);
    update_query->children.push_back(update_query->table);

    node = update_query;
    return true;
}

}

}
