#include <Parsers/Mongo/ParserMongoUpdateQuery.h>

#include <string_view>

#include <rapidjson/document.h>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/IAST_fwd.h>

#include <Parsers/Mongo/MongoConstants.h>
#include <Parsers/Mongo/ParserMongoFilter.h>
#include <Parsers/Mongo/ParserMongoFunction.h>
#include <Parsers/Mongo/ParserMongoQuery.h>
#include <Parsers/Mongo/Utils.h>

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

/** The value an update operator writes. An update statement is data, not an aggregation pipeline:
  * the value of `{"$set": {"name": "$other"}}` is the string `$other` rather than a reference to
  * the column `other`, and `{"$inc": {"n": 1}}` adds the number one. So the value is a constant -
  * every scalar and the Extended JSON wrappers a driver sends for the types JSON cannot represent -
  * or an array of them; a document at the top level of a `$set` is a subdocument, which is refused
  * (see `parseUpdateOperator`).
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

/** The operand of `$inc` and `$mul`, which Mongo requires to be a number: a JSON number or one of
  * the numeric Extended JSON wrappers. `parseUpdateValue` also accepts `null`, booleans, strings
  * and arrays, and `plus(x, NULL)` would silently write `NULL` where Mongo refuses the update.
  */
ASTPtr parseArithmeticOperand(const rapidjson::Value & value, std::string_view operator_name, std::string_view field)
{
    bool is_number = value.IsNumber();
    if (!is_number && value.IsObject() && value.MemberCount() == 1)
    {
        const std::string_view wrapper = stringView(value.MemberBegin()->name);
        is_number = wrapper == "$numberInt" || wrapper == "$numberLong" || wrapper == "$numberDouble" || wrapper == "$numberDecimal";
    }
    if (!is_number)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Cannot apply '{}' to the field '{}' with a non-numeric operand", operator_name, field);
    return parseUpdateValue(value, operator_name, /* documents_are_values = */ false);
}

/// The values `$push` and `$addToSet` append, which `$each` turns into several of them.
VectorWithMemoryTracking<ASTPtr> parseAppendedValues(const rapidjson::Value & value, std::string_view operator_name)
{
    VectorWithMemoryTracking<ASTPtr> values;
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

void parseUpdateOperator(
    std::string_view name,
    const rapidjson::Value & argument,
    VectorWithMemoryTracking<ASTPtr> & assignments,
    const std::shared_ptr<QueryMetadata> & metadata)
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
            /** A document that is not an Extended JSON wrapper is a subdocument, stored as one
              * column per path. Mongo replaces the whole subdocument, so the fields it leaves out
              * must disappear, but which columns hold them is not known when the statement is
              * translated: assigning only the fields it has would keep the others, which is a
              * different document than the one acknowledged. A dotted name such as
              * `{"$set": {"profile.name": "x"}}` sets one field and keeps the others, as in Mongo.
              */
            if (it->value.IsObject() && !tryParseMongoConstant(it->value))
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Assigning a document to the field '{}' with '$set' is not supported: it replaces the whole subdocument, and the "
                    "columns of the fields it leaves out are not known; set the fields one by one with dotted names such as '{}.<field>'",
                    column,
                    column);
            assignments.push_back(makeAssignment(column, parseUpdateValue(it->value, name, /* documents_are_values = */ true)));
        }
        else if (name == "$unset")
            assignments.push_back(makeAssignment(column, makeDefaultValue(column)));
        /// The arithmetic operators take a number, see `parseArithmeticOperand`.
        else if (name == "$inc")
            assignments.push_back(makeAssignment(column, makeASTFunction("plus", field(), parseArithmeticOperand(it->value, name, column))));
        else if (name == "$mul")
            assignments.push_back(makeAssignment(column, makeASTFunction("multiply", field(), parseArithmeticOperand(it->value, name, column))));
        /** `$min` and `$max` compare as Mongo orders values, where `null` is below every other value:
          * `$min` with a `null` on either side writes `null`, and `$max` writes the other side.
          * `least` and `greatest` skip a `NULL` argument instead, or propagate it with
          * `least_greatest_legacy_null_behavior` - one of the two is wrong either way - so they
          * only ever compare two values.
          */
        else if (name == "$min")
        {
            auto value = parseUpdateValue(it->value, name, false);
            auto any_null = makeASTFunction("or", makeASTFunction("isNull", field()), makeASTFunction("isNull", value->clone()));
            assignments.push_back(makeAssignment(
                column, makeASTFunction("if", std::move(any_null), make_intrusive<ASTLiteral>(Field()), makeASTFunction("least", field(), value))));
        }
        else if (name == "$max")
        {
            auto value = parseUpdateValue(it->value, name, false);
            assignments.push_back(makeAssignment(
                column,
                makeASTFunction(
                    "multiIf",
                    makeASTFunction("isNull", field()),
                    value->clone(),
                    makeASTFunction("isNull", value->clone()),
                    field(),
                    makeASTFunction("greatest", field(), value))));
        }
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
            assignments.push_back(makeAssignment(column, makeASTFunction("now64", make_intrusive<ASTLiteral>(Field(UInt64(3))))));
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
            auto values = parseAppendedValues(it->value, name);
            ASTPtr result;
            if (name == "$push")
            {
                result = field();
                for (auto & value : values)
                    result = makeASTFunction("arrayPushBack", result, value);
            }
            else
            {
                /** `$addToSet` appends each value the array does not hold yet, and a value repeated in
                  * its `$each` only once; what the array already holds stays as it is, duplicates
                  * included. The repeated candidates are dropped by `arrayDistinct`, which compares
                  * them by value, as `has` does - `1` and `1.0` are one candidate, though they are
                  * different literals. It also drops `NULL`, which Mongo appends like any other
                  * value, so each candidate is wrapped into a tuple, which is never `NULL`. Once the
                  * repeated candidates are dropped, a candidate can only be held by the original
                  * array - never by what this same operator appends before it - so each one is tested
                  * against the field itself, and the expression grows with the number of candidates.
                  */
                if (values.empty())
                {
                    result = field();
                }
                else
                {
                    auto candidates = makeASTFunction("array");
                    for (auto & value : values)
                        candidates->arguments->children.push_back(std::move(value));

                    auto make_lambda = [](const char * parameter, ASTPtr body)
                    {
                        return makeASTFunction(
                            "lambda", makeASTFunction("tuple", make_intrusive<ASTIdentifier>(parameter)), std::move(body));
                    };
                    auto wrapped = makeASTFunction(
                        "arrayMap",
                        make_lambda("__mongo_value", makeASTFunction("tuple", make_intrusive<ASTIdentifier>("__mongo_value"))),
                        std::move(candidates));
                    auto distinct = makeASTFunction(
                        "arrayMap",
                        make_lambda(
                            "__mongo_candidate",
                            makeASTFunction(
                                "tupleElement",
                                make_intrusive<ASTIdentifier>("__mongo_candidate"),
                                make_intrusive<ASTLiteral>(Field(UInt64(1))))),
                        makeASTFunction("arrayDistinct", std::move(wrapped)));
                    /// The field is named inside this lambda, so its parameter starts with `$`, which Mongo
                    /// does not let the name of a stored field start with, rather than being a name such
                    /// as `__mongo_element` that a field may have and the parameter would capture.
                    auto appended = makeASTFunction(
                        "arrayFilter",
                        make_lambda(
                            "$mongo_element",
                            makeASTFunction("not", makeASTFunction("has", field(), make_intrusive<ASTIdentifier>("$mongo_element")))),
                        std::move(distinct));
                    result = makeASTFunction("arrayConcat", field(), std::move(appended));
                }
            }
            assignments.push_back(makeAssignment(column, std::move(result)));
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
                if (auto constant = tryParseMongoConstant(it->value))
                {
                    /// `has` compares a `NULL` element equal to a `NULL` value, and any other element unequal
                    /// to it, while `notEquals` with a `NULL` on either side is `NULL`, which `arrayFilter`
                    /// takes as false: it would drop every element for a `null` value, and an element that
                    /// is `null` for any value.
                    predicate = makeASTFunction("not", makeASTFunction("has", makeASTFunction("array", constant), element));
                }
                else
                {
                    /** A document of query operators, such as `{"$gte": 5}`, removes the elements that
                      * match it. They are translated the way the operators of `$elemMatch` are: the
                      * element is bound to the lambda parameter, and the operators become a condition
                      * on it. A document of field names, which matches the embedded documents of an
                      * array of documents, has no such translation - the fields of an element are not
                      * columns - so it is refused, as it is in `$elemMatch`. A condition that is `NULL`
                      * for an element does not match it, so the element is kept.
                      */
                    if (!it->value.IsObject() || it->value.MemberCount() == 0)
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS, "The argument of '$pull' must be a constant or a non empty document of query operators");
                    for (auto member = it->value.MemberBegin(); member != it->value.MemberEnd(); ++member)
                        if (!stringView(member->name).starts_with("$"))
                            throw Exception(
                                ErrorCodes::NOT_IMPLEMENTED,
                                "'$pull' is only supported on an array of values, not with a condition on the fields of an array of documents");

                    ASTPtr condition;
                    if (!MongoIdentityFunction(copyValue(it->value, metadata->getAllocator()), metadata, element_name).parseImpl(condition))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot translate the argument of '$pull'");
                    predicate = makeASTFunction(
                        "not", makeASTFunction("ifNull", std::move(condition), make_intrusive<ASTLiteral>(Field(UInt64(0)))));
                }
            }
            else
            {
                if (!it->value.IsArray())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$pullAll' must be an array");
                auto array = makeASTFunction("array");
                for (const auto & value : it->value.GetArray())
                {
                    auto constant = tryParseMongoConstant(value);
                    if (!constant)
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only constants are supported in the array of '$pullAll'");
                    array->arguments->children.push_back(std::move(constant));
                }
                predicate = makeASTFunction("not", makeASTFunction("has", array, element));
            }

            auto parameters = makeASTFunction("tuple", make_intrusive<ASTIdentifier>(element_name));
            auto lambda = makeASTFunction("lambda", std::move(parameters), std::move(predicate));
            assignments.push_back(makeAssignment(column, makeASTFunction("arrayFilter", std::move(lambda), field())));
        }
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The update operator '{}' is not supported", name);
    }
}


}

ASTPtr parseMongoUpdateStatement(const rapidjson::Value & update, const std::shared_ptr<QueryMetadata> & metadata)
{
    if (!update.IsObject() || update.MemberCount() == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "An update statement must be a non empty document of update operators");

    /// Every operator of the statement contributes to the same list of assignments, so a statement
    /// that both sets and increments is one `ALTER TABLE ... UPDATE` rather than two conditions.
    VectorWithMemoryTracking<ASTPtr> assignments;
    for (auto it = update.MemberBegin(); it != update.MemberEnd(); ++it)
    {
        auto name = stringView(it->name);
        if (!name.starts_with("$"))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Replacing a whole document is not supported; the update statement must hold update operators");
        parseUpdateOperator(name, it->value, assignments, metadata);
    }

    /** Two operators of the same statement that write the same field are a conflict in Mongo, and
      * a mutation can only assign a column once, so the field is named here rather than leaving
      * the generic complaint of `ALTER TABLE ... UPDATE` to explain it.
      */
    UnorderedSetWithMemoryTracking<std::string> written;
    for (const auto & assignment : assignments)
    {
        const auto & column = assignment->as<const ASTAssignment &>().column_name;
        if (!written.insert(column).second)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The update statement writes the field '{}' more than once", column);
    }

    auto expression_list = make_intrusive<ASTExpressionList>();
    for (auto & assignment : assignments)
        expression_list->children.push_back(std::move(assignment));
    return expression_list;
}

bool ParserMongoUpdateQuery::parseImpl(ASTPtr & node)
{
    /// `updateMany` is parsed from a two element array: the filter and the update statement.
    if (!data.IsArray() || data.Size() != 2)
        return false;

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

    auto update_operation = parseMongoUpdateStatement(data[1], metadata);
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

    /// `$divide` of two integers is a double, whatever `sql_compatible_division_for_integers` the
    /// user has: `normalizeDivision` honours the setting of the query, as for a `find`.
    auto settings = make_intrusive<ASTSetQuery>();
    settings->is_standalone = false;
    settings->changes.emplace_back("sql_compatible_division_for_integers", Field(UInt64(0)));
    update_query->settings_ast = settings;
    update_query->children.push_back(std::move(settings));

    node = update_query;
    return true;
}

}

}
