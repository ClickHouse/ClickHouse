#include <Functions/FunctionSQLJSON.h>
#include <Functions/FunctionFactory.h>
#include <Columns/ColumnObject.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/NullableUtils.h>
#include <Interpreters/castColumn.h>
#include <Common/SipHash.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool json_type_escape_dots_in_keys;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
}

namespace
{

using JSONPathLocation = DataTypeObject::JSONPathLocation;

void checkPathArgumentType(const DataTypePtr & type)
{
    auto nested_type = removeNullable(type);
    if (!isString(nested_type) && !(type->isNullable() && isNothing(nested_type)))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Second argument of JSONPath functions must be a String JSONPath, "
                        "a Tuple(String) of JSONPaths, or an Array(String) of JSONPaths, illegal type: {}",
                        type->getName());
}

/// The constant JSONPath argument, or `std::nullopt` for `NULL` or a non-constant argument.
std::optional<String> tryGetConstantPath(const ColumnWithTypeAndName & argument)
{
    if (!argument.column || !isColumnConst(*argument.column))
        return std::nullopt;
    Field path = (*argument.column)[0];
    if (path.isNull())
        return std::nullopt;
    return path.safeGet<String>();
}

DataTypePtr getEmptyObjectType(const DataTypeObject & object_type)
{
    return std::make_shared<DataTypeObject>(object_type.getSchemaFormat(), object_type.getMaxDynamicPaths(), object_type.getMaxDynamicTypes());
}

String getLocationName(const JSONPathLocation & location)
{
    String name;
    for (const auto & step : location.steps)
        name += (name.empty() ? "" : ".") + step.name;
    return name;
}

JSONPathLocation locateJSONPathArgument(
    const String & function_name,
    SQLJSONFunctionKind kind,
    const DataTypeObject & object_type,
    const String & path,
    UInt64 max_parser_depth,
    UInt64 max_parser_backtracks,
    bool escape_dots_in_keys)
{
    bool parsed = false;
    auto keys = tryParseJSONPathMemberNames(path, max_parser_depth, max_parser_backtracks, &parsed);
    if (!parsed)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unable to parse JSONPath");
    if (!keys)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Function {} supports only a JSONPath of member accesses like '$.a.b' for a JSON argument, got '{}'",
                        function_name, path);

    auto location = object_type.locateJSONPath(*keys, escape_dots_in_keys);
    if (location.kind == JSONPathLocation::Kind::Inside)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Function {} does not support a JSONPath into `{}` of type {} for a JSON argument, got '{}'",
                        function_name, getLocationName(location), location.value_type->getName(), path);

    if (kind == SQLJSONFunctionKind::Query && location.kind == JSONPathLocation::Kind::Value)
    {
        auto value_type = removeLowCardinalityAndNullable(location.value_type);
        if (isTuple(value_type) || isMap(value_type) || isVariant(value_type) || isDynamic(value_type))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "Function {} does not support a value of type {} for a JSON argument, got '{}'",
                            function_name, location.value_type->getName(), path);
    }

    return location;
}

/// The type of the object `JSON_QUERY` returns for a location other than the root.
DataTypePtr getQueryResultType(const JSONPathLocation & location)
{
    const auto & object_type = assert_cast<const DataTypeObject &>(*location.object_type);
    switch (location.kind)
    {
        case JSONPathLocation::Kind::Value:
            if (isObject(removeNullable(location.value_type)))
                return location.value_type;
            if (location.steps.back().is_tuple_element)
                return getEmptyObjectType(object_type);
            return object_type.getSubcolumnType(DataTypeObject::getSubObjectSubcolumnName(location.path));
        case JSONPathLocation::Kind::Path:
            return object_type.getSubcolumnType(DataTypeObject::getSubObjectSubcolumnName(location.path));
        case JSONPathLocation::Kind::Absent:
            return getEmptyObjectType(object_type);
        case JSONPathLocation::Kind::Root:
        case JSONPathLocation::Kind::Inside:
            break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected location of a JSONPath for function JSON_QUERY");
}

ColumnPtr combineNullMaps(const ColumnPtr & lhs, const ColumnPtr & rhs)
{
    if (!lhs)
        return rhs;
    if (!rhs)
        return lhs;

    const auto & lhs_data = assert_cast<const ColumnUInt8 &>(*lhs).getData();
    const auto & rhs_data = assert_cast<const ColumnUInt8 &>(*rhs).getData();
    auto result = ColumnUInt8::create(lhs_data.size());
    auto & result_data = result->getData();
    for (size_t i = 0; i != result_data.size(); ++i)
        result_data[i] = static_cast<UInt8>(lhs_data[i] || rhs_data[i]);
    return result;
}

ColumnPtr makeNullableResult(const ColumnPtr & result, const DataTypePtr & result_type, const ColumnPtr & null_map)
{
    if (!result_type->isNullable())
        return result;
    if (const auto * nullable_result = checkAndGetColumn<ColumnNullable>(result.get()))
        return ColumnNullable::create(nullable_result->getNestedColumnPtr(), combineNullMaps(nullable_result->getNullMapColumnPtr(), null_map));
    return ColumnNullable::create(result, null_map ? null_map : ColumnUInt8::create(result->size(), static_cast<UInt8>(0)));
}

}

FunctionSQLJSONForObjectBase::FunctionSQLJSONForObjectBase(ContextPtr context, SQLJSONFunctionKind kind_)
    : kind(kind_)
    , max_parser_depth(context->getSettingsRef()[Setting::max_parser_depth])
    , max_parser_backtracks(context->getSettingsRef()[Setting::max_parser_backtracks])
    , escape_dots_in_keys(context->getSettingsRef()[Setting::json_type_escape_dots_in_keys])
{
}

void FunctionSQLJSONForObjectBase::updateHash(SipHash & hash) const
{
    hash.update(escape_dots_in_keys);
}

DataTypePtr FunctionSQLJSONForObjectBase::getReturnTypeImpl(const DataTypes & arguments) const
{
    ColumnsWithTypeAndName columns;
    columns.reserve(arguments.size());
    for (const auto & type : arguments)
        columns.emplace_back(nullptr, type, String{});
    return getReturnTypeImpl(columns);
}

DataTypePtr FunctionSQLJSONForObjectBase::getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const
{
    if (arguments.size() < 2)
        throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION, "Function {} requires at least 2 arguments", getName());

    const auto & path_type = arguments[1].type;
    if (FunctionSQLJSONHelpers::isMultiPathType(path_type))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Function {} does not support several JSONPaths for a JSON argument", getName());
    checkPathArgumentType(path_type);

    auto object_type = removeNullable(arguments[0].type);
    const auto & object = assert_cast<const DataTypeObject &>(*object_type);

    std::optional<JSONPathLocation> location;
    if (auto path = tryGetConstantPath(arguments[1]))
        location = locateJSONPathArgument(getName(), kind, object, *path, max_parser_depth, max_parser_backtracks, escape_dots_in_keys);

    if (kind == SQLJSONFunctionKind::Value)
        return object.getDynamicType();

    DataTypePtr result_type;
    if (kind == SQLJSONFunctionKind::Exists)
    {
        result_type = std::make_shared<DataTypeUInt8>();
    }
    else if (location)
    {
        if (location->kind == JSONPathLocation::Kind::Root)
            result_type = arguments[0].type;
        else
            result_type = location->crossesNullable() ? makeNullable(getQueryResultType(*location)) : getQueryResultType(*location);
    }
    else if (arguments[1].column && isColumnConst(*arguments[1].column))
    {
        /// A `NULL` path.
        result_type = object_type;
    }
    else
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Function {} requires a constant JSONPath for a JSON argument", getName());
    }

    if (arguments[0].type->isNullable() || path_type->isNullable())
        result_type = makeNullable(result_type);
    return result_type;
}

ColumnPtr FunctionSQLJSONForObjectBase::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
{
    using Kind = JSONPathLocation::Kind;

    if (!isColumnConst(*arguments[1].column))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Second argument of JSONPath functions must be a constant String, "
                        "a Tuple(String) of JSONPaths, or an Array(String) of JSONPaths");

    auto path = tryGetConstantPath(arguments[1]);
    if (!path)
        return result_type->createColumnConstWithDefaultValue(input_rows_count);

    auto object_type = removeNullable(arguments[0].type);
    auto location = locateJSONPathArgument(
        getName(), kind, assert_cast<const DataTypeObject &>(*object_type), *path, max_parser_depth, max_parser_backtracks, escape_dots_in_keys);

    ColumnPtr argument_column = arguments[0].column->convertToFullColumnIfConst();
    ColumnPtr argument_null_map;
    ColumnPtr column = argument_column;
    if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(argument_column.get()))
    {
        argument_null_map = nullable_column->getNullMapColumnPtr();
        column = nullable_column->getNestedColumnPtr();
    }

    if (kind == SQLJSONFunctionKind::Query && location.kind == Kind::Root)
        return makeNullableResult(argument_column, result_type, nullptr);

    /// Follow the steps: the column of the value, the column of the object that holds the last step, and the rows where
    /// a `Nullable` value on the way is NULL.
    DataTypePtr type = object_type;
    ColumnPtr parent_column = column;
    ColumnPtr inner_null_map;
    for (const auto & step : location.steps)
    {
        parent_column = column;
        if (step.is_tuple_element)
        {
            column = assert_cast<const ColumnTuple &>(*column).getColumnPtr(step.tuple_position);
            type = assert_cast<const DataTypeTuple &>(*type).getElement(step.tuple_position);
        }
        else
        {
            column = assert_cast<const ColumnObject &>(*column).getTypedPaths().at(step.name);
            type = assert_cast<const DataTypeObject &>(*type).getTypedPaths().at(step.name);
        }

        if (step.nullable)
        {
            const auto & nullable_column = assert_cast<const ColumnNullable &>(*column);
            inner_null_map = combineNullMaps(inner_null_map, nullable_column.getNullMapColumnPtr());
            column = nullable_column.getNestedColumnPtr();
            type = removeNullable(type);
        }
    }

    const auto & innermost_object_type = assert_cast<const DataTypeObject &>(*location.object_type);
    switch (kind)
    {
        case SQLJSONFunctionKind::Value:
        {
            ColumnPtr result;
            if (location.kind == Kind::Path)
                result = castColumn({innermost_object_type.extractPathLiteralColumn(location.path, column), innermost_object_type.getDynamicType(), ""}, result_type);
            else if (location.kind == Kind::Value)
                result = castColumn({column, type, ""}, result_type);
            else
                return result_type->createColumnConstWithDefaultValue(input_rows_count);

            if (auto null_map = combineNullMaps(inner_null_map, argument_null_map))
                result = NullableSubcolumnCreator(null_map).create(result, result_type);
            return result;
        }
        case SQLJSONFunctionKind::Query:
        {
            ColumnPtr result;
            if (location.kind == Kind::Path)
                result = innermost_object_type.getSubcolumn(DataTypeObject::getSubObjectSubcolumnName(location.path), column);
            else if (location.kind == Kind::Value && isObject(removeNullable(type)))
                result = column;
            else if (location.kind == Kind::Value && !location.steps.back().is_tuple_element)
                result = innermost_object_type.getSubcolumn(DataTypeObject::getSubObjectSubcolumnName(location.path), parent_column);
            else
                result = getEmptyObjectType(innermost_object_type)->createColumnConstWithDefaultValue(input_rows_count)->convertToFullColumnIfConst();
            return makeNullableResult(result, result_type, combineNullMaps(inner_null_map, argument_null_map));
        }
        case SQLJSONFunctionKind::Exists:
        {
            auto exists = ColumnUInt8::create(input_rows_count, static_cast<UInt8>(location.kind != Kind::Absent));
            auto & exists_data = exists->getData();
            if (location.kind == Kind::Path)
            {
                auto combined = innermost_object_type.getSubcolumn(DataTypeObject::getCombinedSubcolumnName(location.path), column);
                for (size_t i = 0; i != input_rows_count; ++i)
                    exists_data[i] = static_cast<UInt8>(!combined->isNullAt(i));
            }
            if (inner_null_map)
            {
                const auto & inner_null_map_data = assert_cast<const ColumnUInt8 &>(*inner_null_map).getData();
                for (size_t i = 0; i != input_rows_count; ++i)
                    if (inner_null_map_data[i])
                        exists_data[i] = 0;
            }
            return makeNullableResult(std::move(exists), result_type, argument_null_map);
        }
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected kind of function {}", getName());
}

SQLJSONOverloadResolverBase::SQLJSONOverloadResolverBase(FunctionPtr string_function, FunctionPtr object_function)
    : string_resolver(std::make_shared<FunctionToOverloadResolverAdaptor>(std::move(string_function)))
    , object_resolver(std::make_shared<FunctionToOverloadResolverAdaptor>(std::move(object_function)))
{
}

const FunctionToOverloadResolverAdaptor & SQLJSONOverloadResolverBase::chooseResolver(const DataTypePtr & first_argument_type) const
{
    if (first_argument_type && isObject(removeNullable(first_argument_type)))
        return *object_resolver;
    return *string_resolver;
}

DataTypePtr SQLJSONOverloadResolverBase::getReturnTypeImpl(const DataTypes & arguments) const
{
    return chooseResolver(arguments.empty() ? nullptr : arguments[0]).getReturnTypeImpl(arguments);
}

DataTypePtr SQLJSONOverloadResolverBase::getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const
{
    return chooseResolver(arguments.empty() ? nullptr : arguments[0].type).getReturnType(arguments);
}

FunctionBasePtr SQLJSONOverloadResolverBase::buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/) const
{
    return chooseResolver(arguments.empty() ? nullptr : arguments[0].type).build(arguments);
}

REGISTER_FUNCTION(SQLJSON)
{
    /// JSON_EXISTS
    {
        FunctionDocumentation::Description description = R"(
If the value exists in the JSON document, `1` will be returned.
If the value does not exist, `0` will be returned.

Since version 26.12, `json` can be a value of the [`JSON`](/reference/data-types/newjson) type, with a path of member accesses like `$.a.b`. The function then reads only the subcolumn of the path.
It returns whether the path has a value or a non-empty object.
        )";
        FunctionDocumentation::Syntax syntax = "JSON_EXISTS(json, path)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "A string with valid JSON, or a value of the `JSON` type.", {"String", "JSON"}},
            {"path", "A string representing the path.", {"String"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns `1` if the value exists in the JSON document, otherwise `0`.", {"UInt8"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSON_EXISTS('{"hello":1}', '$.hello');
SELECT JSON_EXISTS('{"hello":{"world":1}}', '$.hello.world');
SELECT JSON_EXISTS('{"hello":["world"]}', '$.hello[*]');
SELECT JSON_EXISTS('{"hello":["world"]}', '$.hello[0]');
            )",
            R"(
┌─JSON_EXISTS('{"hello":1}', '$.hello')─┐
│                                     1 │
└───────────────────────────────────────┘
┌─JSON_EXISTS('{"hello":{"world":1}}', '$.hello.world')─┐
│                                                     1 │
└───────────────────────────────────────────────────────┘
┌─JSON_EXISTS('{"hello":["world"]}', '$.hello[*]')─┐
│                                                1 │
└──────────────────────────────────────────────────┘
┌─JSON_EXISTS('{"hello":["world"]}', '$.hello[0]')─┐
│                                                1 │
└──────────────────────────────────────────────────┘
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {21, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<SQLJSONOverloadResolver<NameJSONExists, JSONExistsImpl>>(documentation);
    }

    /// JSON_QUERY
    {
        FunctionDocumentation::Description description = R"(
Parses a JSON and extract a value as a JSON array or JSON object.
If the value does not exist, an empty string will be returned.

Since version 26.12, `json` can be a value of the [`JSON`](/reference/data-types/newjson) type, with a path of member accesses like `$.a.b`. The function then reads only the subcolumn of the path.
It returns the object at the path as `JSON`, as `json.^a.b` does.
        )";
        FunctionDocumentation::Syntax syntax = "JSON_QUERY(json, path)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "A string with valid JSON, or a value of the `JSON` type.", {"String", "JSON"}},
            {"path", "A string representing the path.", {"String"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the extracted JSON array or JSON object as a string, or an empty string if the value does not exist. For a `JSON` argument, returns the object at the path.", {"String", "JSON"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSON_QUERY('{"hello":"world"}', '$.hello');
SELECT JSON_QUERY('{"array":[[0, 1, 2, 3, 4, 5], [0, -1, -2, -3, -4, -5]]}', '$.array[*][0 to 2, 4]');
SELECT JSON_QUERY('{"hello":2}', '$.hello');
SELECT toTypeName(JSON_QUERY('{"hello":2}', '$.hello'));
            )",
            R"(
["world"]
[0, 1, 4, 0, -1, -4]
[2]
String
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {21, 8};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<SQLJSONOverloadResolver<NameJSONQuery, JSONQueryImpl>>(documentation);
    }

    /// JSON_VALUE
    {
        FunctionDocumentation::Description description = R"(
Parses a JSON and extract a value as a JSON scalar. If the value does not exist, an empty string will be returned by default.

This function is controlled by the following settings:
- by SET `function_json_value_return_type_allow_nullable` = `true`, `NULL` will be returned. If the value is complex type (such as: struct, array, map), an empty string will be returned by default.
- by SET `function_json_value_return_type_allow_complex` = `true`, the complex value will be returned.

Since version 26.12, `json` can be a value of the [`JSON`](/reference/data-types/newjson) type, with a path of member accesses like `$.a.b`. The function then reads only the subcolumn of the path.
It returns the value at the path as `Dynamic`, as `json.a.b` does.
        )";
        FunctionDocumentation::Syntax syntax = "JSON_VALUE(json, path)";
        FunctionDocumentation::Arguments arguments = {
            {"json", "A string with valid JSON, or a value of the `JSON` type.", {"String", "JSON"}},
            {"path", "A string representing the path.", {"String"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {"Returns the extracted JSON scalar as a string, or an empty string if the value does not exist. For a `JSON` argument, returns the value at the path.", {"String", "Dynamic"}};
        FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT JSON_VALUE('{"hello":"world"}', '$.hello');
SELECT JSON_VALUE('{"array":[[0, 1, 2, 3, 4, 5], [0, -1, -2, -3, -4, -5]]}', '$.array[*][0 to 2, 4]');
SELECT JSON_VALUE('{"hello":2}', '$.hello');
SELECT JSON_VALUE('{"hello":"world"}', '$.b') settings function_json_value_return_type_allow_nullable=true;
            )",
            R"(
world
0
2
\N
            )"
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {21, 11};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::JSON;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
        factory.registerFunction<SQLJSONOverloadResolver<NameJSONValue, JSONValueImpl>>(documentation);
    }
}

}
