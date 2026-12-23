#include <AggregateFunctions/IAggregateFunction.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <Core/Defines.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/getLeastSupertype.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/misc.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <TableFunctions/TableFunctionFactory.h>

namespace DB
{
namespace ServerSetting
{
    extern const ServerSettingsBool enable_uuids_for_columns;
}

namespace Setting
{
    extern const SettingsBool enable_time_time64_type;
    extern const SettingsBool enable_nullable_tuple_type;
    extern const SettingsBool allow_suspicious_fixed_string_types;
    extern const SettingsBool allow_suspicious_low_cardinality_types;
    extern const SettingsBool allow_suspicious_variant_types;
    extern const SettingsBool allow_suspicious_aggregate_function_version_0;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsBool validate_experimental_and_suspicious_types_inside_nested_types;
}

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int LOGICAL_ERROR;
extern const int SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY;
extern const int ILLEGAL_COLUMN;

}

DataTypeValidationSettings::DataTypeValidationSettings(const DB::Settings & settings)
    : allow_suspicious_low_cardinality_types(settings[Setting::allow_suspicious_low_cardinality_types])
    , allow_suspicious_fixed_string_types(settings[Setting::allow_suspicious_fixed_string_types])
    , allow_suspicious_variant_types(settings[Setting::allow_suspicious_variant_types])
    , allow_suspicious_aggregate_function_version_0(settings[Setting::allow_suspicious_aggregate_function_version_0])
    , validate_nested_types(settings[Setting::validate_experimental_and_suspicious_types_inside_nested_types])
    , enable_time_time64_type(settings[Setting::enable_time_time64_type])
    , enable_nullable_tuple_type(settings[Setting::enable_nullable_tuple_type])
{
}

namespace
{

/// A type name does not keep an explicit state version 0, so it reads back as the function's default version.
void checkAggregateFunctionStateVersion(const IDataType & type, bool check_arguments)
{
    const auto * aggregate_type = typeid_cast<const DataTypeAggregateFunction *>(&type);
    if (aggregate_type && aggregate_type->getVersionIfExplicit() == 0 && aggregate_type->getFunction()->getDefaultVersion() != 0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot use state version 0 of aggregate function {} in a type, because the type name does not keep it "
            "and reads back as the default state version {}. "
            "Set setting allow_suspicious_aggregate_function_version_0 = 1 in order to allow it",
            aggregate_type->getFunctionName(),
            aggregate_type->getFunction()->getDefaultVersion());

    if (!check_arguments)
        return;

    /// The argument types of `AggregateFunction` and `SimpleAggregateFunction` are not children in the type tree.
    auto check_types = [](const DataTypes & types)
    {
        for (const auto & argument_type : types)
            forEachInTypeTree(*argument_type, [](const IDataType & nested) { checkAggregateFunctionStateVersion(nested, true); });
    };
    if (aggregate_type)
        check_types(aggregate_type->getArgumentsDataTypes());
    if (const auto * simple = typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(type.getCustomName()))
        check_types(simple->getArgumentsDataTypes());
}

ContextPtr getStructureContext(const ContextPtr & context)
{
    /// Outside a query, a structure is parsed when a table defined by a table function is loaded or its storage is created,
    /// and a DDL worker replays a query its initiator has checked.
    if ((context->hasQueryContext() && !context->isDDLOrOnClusterInternal())
        || context->getSettingsRef()[Setting::allow_suspicious_aggregate_function_version_0])
        return context;
    auto structure_context = Context::createCopy(context);
    structure_context->setSetting("allow_suspicious_aggregate_function_version_0", 1);
    return structure_context;
}

/// A structure string of a fresh table definition is user-written declarations, so its `COLUMN_UUID`
/// clauses follow the same rules as an outer column list: reject them when the feature is disabled and
/// reject an explicit nil UUID.
void validateColumnUUIDClauses(const ASTExpressionList & declarations, const ContextPtr & context, bool validate)
{
    if (!validate)
        return;

    const bool enable_column_uuids = context->getServerSettings()[ServerSetting::enable_uuids_for_columns];
    for (const auto & child : declarations.children)
    {
        const auto & column = child->as<const ASTColumnDeclaration &>();
        if (!enable_column_uuids && column.hasUUID())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Column UUIDs are disabled on this server by the `enable_uuids_for_columns` setting, "
                "cannot specify `COLUMN_UUID` for column {}",
                backQuote(column.name));
        if (column.hasUUID() && column.getUUID() == UUIDHelpers::Nil)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "COLUMN_UUID cannot be the nil UUID for column {}",
                backQuote(column.name));
    }
}

}


void validateDataType(const DataTypePtr & type_to_check, const DataTypeValidationSettings & settings)
{
    auto validate_callback = [&](const IDataType & data_type)
    {
        if (!settings.allow_suspicious_low_cardinality_types)
        {
            if (const auto * lc_type = typeid_cast<const DataTypeLowCardinality *>(&data_type))
            {
                auto unwrapped = removeNullable(lc_type->getDictionaryType());

                /// It is allowed having LowCardinality(UUID) because often times UUIDs are highly repetitive in tables,
                /// and their relatively large size provides opportunity for better performance.

                if (!isStringOrFixedString(unwrapped) && !isUUID(unwrapped))
                    throw Exception(
                        ErrorCodes::SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY,
                        "Creating columns of type {} is prohibited by default due to expected negative impact on performance. "
                        "It can be enabled with the `allow_suspicious_low_cardinality_types` setting",
                        lc_type->getName());
            }
        }

        if (!settings.allow_suspicious_fixed_string_types)
        {
            if (const auto * fixed_string = typeid_cast<const DataTypeFixedString *>(&data_type))
            {
                if (fixed_string->getN() > MAX_FIXEDSTRING_SIZE_WITHOUT_SUSPICIOUS)
                    throw Exception(
                        ErrorCodes::ILLEGAL_COLUMN,
                        "Cannot create column with type '{}' because fixed string with size > {} is suspicious. "
                        "Set setting allow_suspicious_fixed_string_types = 1 in order to allow it",
                        data_type.getName(),
                        MAX_FIXEDSTRING_SIZE_WITHOUT_SUSPICIOUS);
            }
        }

        if (!settings.allow_suspicious_variant_types)
        {
            if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(&data_type))
            {
                const auto & variants = variant_type->getVariants();
                chassert(!variants.empty());
                for (size_t i = 0; i < variants.size() - 1; ++i)
                {
                    for (size_t j = i + 1; j < variants.size(); ++j)
                    {
                        /// Don't consider bool as similar to something (like number).
                        if (isBool(variants[i]) || isBool(variants[j]))
                            continue;

                        const auto * custom_name = variant_type->getCustomName();
                        if (custom_name && custom_name->getName() == "Geometry")
                            continue;

                        if (auto supertype = tryGetLeastSupertype(DataTypes{variants[i], variants[j]}))
                        {
                            throw Exception(
                                ErrorCodes::ILLEGAL_COLUMN,
                                "Cannot create column with type '{}' because variants '{}' and '{}' have similar types and working with values "
                                "of these types may lead to ambiguity. "
                                "Consider using common single variant '{}' instead of these 2 variants or set setting allow_suspicious_variant_types = 1 "
                                "in order to allow it",
                                data_type.getName(),
                                variants[i]->getName(),
                                variants[j]->getName(),
                                supertype->getName());
                        }
                    }
                }
            }
        }

        if (!settings.allow_suspicious_aggregate_function_version_0)
            checkAggregateFunctionStateVersion(data_type, settings.validate_nested_types);

        if (!settings.enable_time_time64_type)
        {
            if (isTime(data_type))
            {
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot create column with type '{}' because Time type is not allowed. "
                    "Set setting enable_time_time64_type = 1 in order to allow it",
                    data_type.getName());
            }
            if (isTime64(data_type))
            {
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot create column with type '{}' because Time64 type is not allowed. "
                    "Set setting enable_time_time64_type = 1 in order to allow it",
                    data_type.getName());
            }
        }

        if (!settings.enable_nullable_tuple_type)
        {
            if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&data_type))
            {
                if (isTuple(nullable_type->getNestedType()))
                {
                    throw Exception(
                        ErrorCodes::ILLEGAL_COLUMN,
                        "Cannot create column with type '{}' because Nullable Tuple type is not allowed. "
                        "Set setting enable_nullable_tuple_type = 1 in order to allow it",
                        data_type.getName());
                }
            }
        }
    };

    if (settings.validate_nested_types)
        forEachInTypeTree(*type_to_check, validate_callback);
    else
        validate_callback(*type_to_check);
}

void validateAggregateFunctionTypes(const DataTypePtr & type, const Settings & settings)
{
    forEachInTypeTree(*type, [&](const IDataType & data_type)
    {
        if (const auto * aggregate_function_type = typeid_cast<const DataTypeAggregateFunction *>(&data_type))
            aggregate_function_type->getFunction()->checkAllowedBySettings(settings);
    });
}

void markContextForStoredDefinition(const ContextMutablePtr & context)
{
    context->setCheckAggregateFunctionsAgainstSettings(false);
}

ContextMutablePtr createContextForStoredDefinition(const ContextPtr & context)
{
    auto stored_context = Context::createCopy(context);
    markContextForStoredDefinition(stored_context);
    return stored_context;
}

ColumnsDescription parseColumnsListFromString(const std::string & structure, const ContextPtr & context, bool validate_column_uuid_clauses)
{
    ParserColumnDeclarationList parser(true, true);
    const Settings & settings = context->getSettingsRef();

    ASTPtr columns_list_raw = parseQuery(
        parser,
        structure,
        "columns declaration list",
        settings[Setting::max_query_size],
        settings[Setting::max_parser_depth],
        settings[Setting::max_parser_backtracks]);

    const auto * declarations = dynamic_cast<ASTExpressionList *>(columns_list_raw.get());
    if (!declarations)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not cast AST to ASTExpressionList");

    validateColumnUUIDClauses(*declarations, context, validate_column_uuid_clauses);

    auto columns_list = make_intrusive<ASTColumns>();
    columns_list->set(columns_list->columns, columns_list_raw);
    auto structure_context = getStructureContext(context);
    auto columns = InterpreterCreateQuery::getColumnsDescription(*columns_list, structure_context, LoadingStrictnessLevel::CREATE);
    auto validation_settings = DataTypeValidationSettings(structure_context->getSettingsRef());
    for (const auto & [name, type] : columns.getAll())
    {
        validateDataType(type, validation_settings);
        /// Persistent table functions reparse their structure without a query context or as a stored definition, it was validated on creation.
        if (context->shouldCheckAggregateFunctionsAgainstSettings())
            validateAggregateFunctionTypes(type, context->getSettingsRef());
    }
    return columns;
}

void validateColumnUUIDClausesInStructure(const std::string & structure, const ContextPtr & context)
{
    ParserColumnDeclarationList parser(true, true);
    const Settings & settings = context->getSettingsRef();

    ASTPtr columns_list_raw = parseQuery(
        parser,
        structure,
        "columns declaration list",
        settings[Setting::max_query_size],
        settings[Setting::max_parser_depth],
        settings[Setting::max_parser_backtracks]);

    const auto * declarations = dynamic_cast<ASTExpressionList *>(columns_list_raw.get());
    if (!declarations)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not cast AST to ASTExpressionList");

    validateColumnUUIDClauses(*declarations, context, /*validate=*/ true);
}

namespace
{

bool containsCaseInsensitive(std::string_view haystack, std::string_view needle)
{
    auto it = std::search(
        haystack.begin(), haystack.end(), needle.begin(), needle.end(),
        [](char lhs, char rhs) { return toLowerASCII(lhs) == toLowerASCII(rhs); });
    return it != haystack.end();
}

/// Parses a structure string and removes `COLUMN_UUID` clauses from it. Returns false if the string
/// is not a column declaration list or has no such clauses.
bool tryResetColumnUUIDsInStructureString(const String & structure, String & result)
{
    ParserColumnDeclarationList parser(/*require_type=*/true, /*allow_null_modifiers=*/true);
    String error;
    const char * start = structure.data();
    const char * end = start + structure.size();
    ASTPtr declarations_ast;
    try
    {
        declarations_ast = tryParseQuery(
            parser,
            start,
            end,
            error,
            /*hilite=*/false,
            "column declaration list",
            /*allow_multi_statements=*/false,
            /*max_query_size=*/0,
            DBMS_DEFAULT_MAX_PARSER_DEPTH,
            DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
            /*skip_insignificant=*/true);
    }
    catch (const Exception &)
    {
        return false;
    }
    if (!declarations_ast)
        return false;

    auto * declarations = declarations_ast->as<ASTExpressionList>();
    if (!declarations)
        return false;

    bool changed = false;
    for (auto & child : declarations->children)
    {
        auto * column = child->as<ASTColumnDeclaration>();
        if (column && column->hasUUID())
        {
            column->resetUUID();
            changed = true;
        }
    }
    if (!changed)
        return false;

    result = declarations->formatWithSecretsOneLine();
    return true;
}

bool tryGetStringArgumentValue(ASTPtr & argument, const ContextPtr & context, String & structure)
{
    if (!argument)
        return false;

    try
    {
        if (const auto * literal = argument->as<ASTLiteral>())
        {
            if (!literal->value.tryGet(structure))
                return false;
        }
        else
        {
            ASTPtr evaluated = evaluateConstantExpressionOrIdentifierAsLiteral(argument, context);
            const auto * evaluated_literal = evaluated->as<ASTLiteral>();
            if (!evaluated_literal || !evaluated_literal->value.tryGet(structure))
                return false;
        }
    }
    catch (...) // Ok: stored definitions may not be evaluable in the current query context
    {
        /// Rendering a stored definition must not reevaluate its expressions in the current query
        /// context: settings may have changed since the definition was accepted. Leave it untouched.
        return false;
    }

    return true;
}

bool columnsMatchForColumnUUIDReset(const ColumnsDescription & candidate, const ColumnsDescription & expected)
{
    const auto candidate_columns = candidate.getAll();
    const auto expected_columns = expected.getAll();
    if (candidate_columns.size() != expected_columns.size())
        return false;

    auto candidate_it = candidate.begin();
    auto expected_it = expected.begin();
    for (; candidate_it != candidate.end(); ++candidate_it, ++expected_it)
    {
        if (candidate_it->name != expected_it->name || !candidate_it->type->equals(*expected_it->type))
            return false;

        /// A schema declaration carries all of its column attributes into the table metadata. Data rows
        /// interpreted as columns produce synthetic columns without a default, codec, TTL or comment. Compare
        /// the declaration attributes too, without evaluating expressions or comparing their formatting, so a
        /// data row like `c1 String DEFAULT noSuchFunction(1) ...` is not mistaken for the table's schema.
        const bool candidate_has_default = candidate_it->default_desc.expression != nullptr;
        const bool expected_has_default = expected_it->default_desc.expression != nullptr;
        if (candidate_has_default != expected_has_default)
            return false;
        if (candidate_has_default
            && (candidate_it->default_desc.kind != expected_it->default_desc.kind
                || candidate_it->default_desc.ephemeral_default != expected_it->default_desc.ephemeral_default))
            return false;
        if ((candidate_it->codec != nullptr) != (expected_it->codec != nullptr))
            return false;
        if ((candidate_it->ttl != nullptr) != (expected_it->ttl != nullptr))
            return false;
        if (candidate_it->comment != expected_it->comment)
            return false;
        if (candidate_it->subcolumn_codecs.empty() != expected_it->subcolumn_codecs.empty())
            return false;
        if (candidate_it->settings != expected_it->settings)
            return false;
        if (candidate_it->statistics.empty() != expected_it->statistics.empty())
            return false;

        const UUID candidate_uuid = candidate.getUUID(candidate_it->name);
        const UUID expected_uuid = expected.getUUID(expected_it->name);
        if (candidate_uuid != UUIDHelpers::Nil && expected_uuid != UUIDHelpers::Nil && candidate_uuid != expected_uuid)
            return false;
    }
    return true;
}

/// Parses declarations for classifying a stored table-function argument as a schema independently of
/// the current query's type-validation settings. Type construction uses the stored-definition rules.
bool tryParseColumnsForColumnUUIDReset(const String & structure, ColumnsDescription & columns, const ContextPtr & context)
{
    ParserColumnDeclarationList parser(true, true);
    const Settings & settings = context->getSettingsRef();
    const char * start = structure.data();
    const char * end = start + structure.size();
    ASTPtr columns_list_raw;
    try
    {
        String error;
        columns_list_raw = tryParseQuery(
            parser,
            start,
            end,
            error,
            false,
            "columns declaration list",
            false,
            settings[Setting::max_query_size],
            settings[Setting::max_parser_depth],
            settings[Setting::max_parser_backtracks],
            true);
    }
    catch (...) // Ok: a data argument that cannot be parsed as declarations is not a structure.
    {
        return false;
    }
    if (!columns_list_raw || !columns_list_raw->as<const ASTExpressionList>())
        return false;

    try
    {
        auto columns_list = make_intrusive<ASTColumns>();
        columns_list->set(columns_list->columns, columns_list_raw);
        columns = InterpreterCreateQuery::getColumnsDescription(
            *columns_list, createContextForStoredDefinition(context), LoadingStrictnessLevel::SECONDARY_CREATE);
    }
    catch (...) // Ok: a data argument whose declarations do not resolve to columns is not a structure.
    {
        return false;
    }
    return true;
}

bool tryGetColumnsForColumnUUIDReset(
    const ASTColumns & columns_list, const ContextPtr & context, ColumnsDescription & columns)
{
    if (!columns_list.columns)
        return false;

    try
    {
        auto columns_copy = boost::static_pointer_cast<ASTColumns>(columns_list.clone());
        columns = InterpreterCreateQuery::getColumnsDescription(
            *columns_copy, createContextForStoredDefinition(context), LoadingStrictnessLevel::SECONDARY_CREATE);
    }
    catch (...) // Ok: a definition whose stored columns cannot be resolved is left untouched.
    {
        return false;
    }
    return true;
}

bool tryResetColumnUUIDsInStructureArgument(
    ASTPtr & argument,
    const ContextPtr & context,
    bool require_valid_column_declaration_list = false,
    const ColumnsDescription * expected_columns = nullptr)
{
    String structure;
    if (!tryGetStringArgumentValue(argument, context, structure))
        return false;

    if (!containsCaseInsensitive(structure, "COLUMN_UUID"))
        return false;

    /// Table functions such as `values` may interpret a data argument as a column declaration list
    /// under the creation query's settings. Compare it with the columns the table actually has instead
    /// of re-validating it with the settings of the current query.
    if (require_valid_column_declaration_list)
    {
        if (!expected_columns)
            return false;

        ColumnsDescription parsed_columns;
        if (!tryParseColumnsForColumnUUIDReset(structure, parsed_columns, context))
            return false;
        if (!columnsMatchForColumnUUIDReset(parsed_columns, *expected_columns))
            return false;
    }

    String stripped;
    if (!tryResetColumnUUIDsInStructureString(structure, stripped))
        return false;

    argument = make_intrusive<ASTLiteral>(stripped);
    return true;
}

ASTPtr * getStructureKeyValueArgument(IAST * argument, const ContextPtr & context)
{
    auto * function = argument ? argument->as<ASTFunction>() : nullptr;
    if (!function || function->name != "equals" || !function->arguments || function->arguments->children.size() != 2)
        return nullptr;

    /// Named collection arguments accept both an identifier and a constant-expression key, so match the
    /// same key representations as the consumer instead of only an `ASTIdentifier`.
    ASTPtr evaluated_key;
    try
    {
        evaluated_key = evaluateConstantExpressionOrIdentifierAsLiteral(function->arguments->children[0], context);
    }
    catch (...) // Ok: a non-constant key expression is not a named-collection override.
    {
        return nullptr;
    }

    const auto * key_literal = evaluated_key ? evaluated_key->as<ASTLiteral>() : nullptr;
    if (!key_literal || key_literal->value.getType() != Field::Types::String
        || key_literal->value.safeGet<String>() != "structure")
        return nullptr;

    return &function->arguments->children[1];
}

bool isObjectStorageTableFunction(std::string_view name)
{
    return name == "s3" || name == "gcs" || name == "cosn" || name == "oss"
        || name == "azureblobstorage" || name == "hdfs" || name == "sftp"
        || name == "iceberg" || name == "icebergs3" || name == "icebergazure"
        || name == "iceberglocal" || name == "iceberghdfs"
        || name == "deltalake" || name == "deltalakes3" || name == "deltalakeazure"
        || name == "deltalakelocal" || name == "hudi"
        || name == "paimon" || name == "paimons3" || name == "paimonazure"
        || name == "paimonhdfs" || name == "paimonlocal";
}

}

void resetColumnUUIDsInTableFunctionStructure(
    IAST * ast_function,
    const ContextPtr & context,
    const ColumnsDescription * table_columns,
    const ASTColumns * table_columns_ast)
{
    if (!context || !ast_function)
        return;

    auto * function = ast_function->as<ASTFunction>();
    if (!function || !function->arguments)
        return;

    ASTs & args = function->arguments->children;
    if (args.empty())
        return;

    auto reset_at = [&](size_t index)
    {
        if (index < args.size())
            tryResetColumnUUIDsInStructureArgument(args[index], context);
    };

    const String name = toLowerCopyASCII(function->name);

    if (name == "null" || name == "input")
    {
        reset_at(0);
        return;
    }

    if (name == "generaterandom")
    {
        for (auto & arg : args)
        {
            if (arg->as<ASTSetQuery>())
                continue;
            if (const auto * literal = arg->as<ASTLiteral>();
                literal && literal->value.getType() != Field::Types::String)
                return;
            tryResetColumnUUIDsInStructureArgument(arg, context);
            return;
        }
        return;
    }

    if (name == "format")
    {
        if (args.size() == 3)
            reset_at(1);
        return;
    }

    if (name == "file")
    {
        if (args.size() > 2)
            reset_at(2);
        return;
    }

    if (name == "url")
    {
        bool has_structure_key_value = false;
        VectorWithMemoryTracking<ASTPtr *> positional_args;
        for (auto & arg : args)
        {
            if (ASTPtr * value = getStructureKeyValueArgument(arg.get(), context))
            {
                tryResetColumnUUIDsInStructureArgument(*value, context);
                has_structure_key_value = true;
                continue;
            }

            if (const auto * arg_function = arg->as<ASTFunction>())
            {
                if (arg_function->name == "headers" || arg_function->name == "equals")
                    continue;
            }

            positional_args.push_back(&arg);
        }

        if (!has_structure_key_value && positional_args.size() > 2)
            tryResetColumnUUIDsInStructureArgument(*positional_args[2], context);
        return;
    }

    if (name == "redis" || name == "executable")
    {
        if (args.size() > 2)
            reset_at(2);
        return;
    }

    if (name == "hive")
    {
        if (args.size() > 3)
            reset_at(3);
        return;
    }

    if (name == "mongodb")
    {
        bool handled_key_value = false;
        for (auto & arg : args)
        {
            if (ASTPtr * value = getStructureKeyValueArgument(arg.get(), context))
            {
                tryResetColumnUUIDsInStructureArgument(*value, context);
                handled_key_value = true;
            }
        }
        if (!handled_key_value && !args[0]->as<ASTIdentifier>())
        {
            const size_t structure_position = args.size() <= 4 ? 2 : 5;
            reset_at(structure_position);
        }
        return;
    }

    if (name == "ytsaurus")
    {
        size_t argument_count = 0;
        ASTPtr * last_argument = nullptr;
        for (auto & arg : args)
        {
            if (arg->as<ASTSetQuery>())
                continue;
            ++argument_count;
            last_argument = &arg;
        }
        if ((argument_count == 2 || argument_count == 4) && last_argument)
            tryResetColumnUUIDsInStructureArgument(*last_argument, context);
        return;
    }

    if (name == "elasticsearch")
    {
        for (auto & arg : args)
            if (ASTPtr * value = getStructureKeyValueArgument(arg.get(), context))
                tryResetColumnUUIDsInStructureArgument(*value, context);
        return;
    }

    if (name == "values")
    {
        if (args.size() > 1 && args[0]->as<ASTLiteral>())
        {
            std::optional<ColumnsDescription> parsed_table_columns;
            const ColumnsDescription * expected_columns = table_columns;
            if (!expected_columns && table_columns_ast)
            {
                ColumnsDescription columns;
                if (tryGetColumnsForColumnUUIDReset(*table_columns_ast, context, columns))
                    parsed_table_columns.emplace(std::move(columns));
            }
            if (!expected_columns && parsed_table_columns)
                expected_columns = &*parsed_table_columns;

            if (expected_columns)
                tryResetColumnUUIDsInStructureArgument(
                    args[0], context, /*require_valid_column_declaration_list=*/ true, expected_columns);
        }
        return;
    }

    if (isObjectStorageTableFunction(name))
    {
        bool has_structure_key_value = false;
        for (auto & arg : args)
        {
            if (ASTPtr * value = getStructureKeyValueArgument(arg.get(), context))
            {
                tryResetColumnUUIDsInStructureArgument(*value, context);
                has_structure_key_value = true;
            }
        }
        if (has_structure_key_value)
            return;

        /// Let the object-storage parser resolve which positional argument is the structure. Its
        /// grammar depends on the function, argument count and discriminator values, so scanning
        /// argument values can rewrite paths or other data. The parser records the original
        /// argument position, including through header rotation and key-value stripping.
        ITableFunction::StructureForColumnUUIDReset resolved_structure;
        try
        {
            ASTPtr ast_copy = ast_function->clone();
            auto table_function = TableFunctionFactory::instance().get(
                ast_copy, context, /*is_replayed_definition=*/ true, /*creates_table=*/ true);
            auto structure = table_function->getStructureForColumnUUIDReset();
            if (!structure)
                return;
            resolved_structure = std::move(*structure);
        }
        catch (...) // Ok: stored definitions that cannot be parsed in the current context are kept as is
        {
            /// A stored definition that cannot be parsed in the current context is kept as is.
            return;
        }

        if (!resolved_structure.argument_index || *resolved_structure.argument_index >= args.size())
            return;
        if (!containsCaseInsensitive(resolved_structure.structure, "COLUMN_UUID"))
            return;

        tryResetColumnUUIDsInStructureArgument(args[*resolved_structure.argument_index], context);
    }
}

bool tryParseColumnsListFromString(
    const std::string & structure, ColumnsDescription & columns, const ContextPtr & context, String & error,
    bool validate_column_uuid_clauses)
{
    ParserColumnDeclarationList parser(true, true);
    const Settings & settings = context->getSettingsRef();

    const char * start = structure.data();
    const char * end = structure.data() + structure.size();
    ASTPtr columns_list_raw;
    try
    {
        columns_list_raw = tryParseQuery(
            parser,
            start,
            end,
            error,
            false,
            "columns declaration list",
            false,
            settings[Setting::max_query_size],
            settings[Setting::max_parser_depth],
            settings[Setting::max_parser_backtracks],
            true);
    }
    catch (const Exception &)
    {
        error = getCurrentExceptionMessage(false);
        return false;
    }
    if (!columns_list_raw)
        return false;

    if (!dynamic_cast<ASTExpressionList *>(columns_list_raw.get()))
    {
        error = fmt::format("Invalid columns declaration list: \"{}\"", structure);
        return false;
    }

    ColumnsDescription parsed_columns;
    try
    {
        auto columns_list = make_intrusive<ASTColumns>();
        columns_list->set(columns_list->columns, columns_list_raw);
        auto structure_context = getStructureContext(context);
        parsed_columns = InterpreterCreateQuery::getColumnsDescription(
            *columns_list, structure_context, LoadingStrictnessLevel::CREATE);
        auto validation_settings = DataTypeValidationSettings(structure_context->getSettingsRef());
        for (const auto & [name, type] : parsed_columns.getAll())
        {
            validateDataType(type, validation_settings);
            if (context->shouldCheckAggregateFunctionsAgainstSettings())
                validateAggregateFunctionTypes(type, context->getSettingsRef());
        }
    }
    catch (...)
    {
        error = getCurrentExceptionMessage(false);
        return false;
    }

    /// Validate UUID clauses only after the string is known to be a valid column declaration
    /// list. Otherwise a data row that merely parses like declarations would be rejected.
    validateColumnUUIDClauses(
        columns_list_raw->as<const ASTExpressionList &>(), context, validate_column_uuid_clauses);

    columns = std::move(parsed_columns);
    return true;
}

namespace
{

void replaceObjectIdentifiersWithLiterals(ASTPtr & ast, const ColumnsDescription & columns)
{
    auto replace_if_not_column = [&](ASTPtr & argument)
    {
        if (const auto * identifier = argument->as<ASTIdentifier>();
            identifier && !columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, identifier->name()))
            argument = make_intrusive<ASTLiteral>(identifier->name());
    };

    if (auto * function = ast->as<ASTFunction>(); function && function->arguments)
    {
        auto & arguments = function->arguments->children;
        if (!arguments.empty() && (functionIsDictGet(function->name) || functionIsJoinGet(function->name)))
            replace_if_not_column(arguments[0]);
        else if (arguments.size() == 2 && functionIsInOrGlobalInOperator(function->name))
            replace_if_not_column(arguments[1]);
    }
    for (auto & child : ast->children)
        replaceObjectIdentifiersWithLiterals(child, columns);
}

}

NameSet getStorageColumnsReadByDefault(const ColumnsDescription & columns, const ColumnDescription & column)
{
    RequiredSourceColumnsVisitor::Data data;
    auto expression = column.default_desc.expression->clone();
    replaceObjectIdentifiersWithLiterals(expression, columns);
    RequiredSourceColumnsVisitor(data).visit(expression);
    NameSet storage_reads;
    for (const auto & read : data.requiredColumns())
    {
        auto read_column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, read);
        storage_reads.insert(read_column ? read_column->getNameInStorage() : read);
    }
    return storage_reads;
}

void removeMisboundDefaultsFromStructureHint(
    ColumnsDescription & structure_hint, const NameToNameSetMap & insertion_columns_by_hint_column, const ColumnsDescription & insertion_columns)
{
    std::unordered_map<String, NameSet> reads;
    for (const auto & column : structure_hint)
        if (column.default_desc.expression)
            reads.emplace(column.name, getStorageColumnsReadByDefault(structure_hint, column));

    NameSet removed;
    for (const auto & [name, required] : reads)
    {
        if (std::ranges::any_of(required, [&](const String & read)
            {
                auto it = insertion_columns_by_hint_column.find(read);
                return it != insertion_columns_by_hint_column.end() && !it->second.contains(read)
                    && insertion_columns.hasColumnOrSubcolumn(GetColumnsOptions::All, read);
            }))
            removed.insert(name);
    }

    for (const auto & name : removed)
        structure_hint.modify(name, [](ColumnDescription & column) { column.default_desc = {}; });
}

String getStructureToSend(const ColumnsDescription & columns, const ColumnsDescription * insertion_columns)
{
    const auto names = columns.getAll().getNameSet();
    std::unordered_map<String, NameSet> reads;
    for (const auto & column : columns)
    {
        if (column.default_desc.kind != ColumnDefaultKind::Default || !column.default_desc.expression
            || column.default_desc.expression->hasSecretParts())
            continue;
        reads.emplace(column.name, getStorageColumnsReadByDefault(columns, column));
    }

    /// The least fixed point, so cycles and self-reads are never sent.
    NameSet sent;
    for (bool changed = true; changed;)
    {
        changed = false;
        for (const auto & [name, required] : reads)
        {
            if (!sent.contains(name) && std::ranges::all_of(required, [&](const String & read)
                    {
                        if (names.contains(read))
                            return !columns.hasDefault(read) || sent.contains(read);
                        /// Not a column of the table the `DEFAULT`s come from either: the nodes resolve the name the same way as
                        /// this server, as a function, dictionary, table or set.
                        return !insertion_columns || !insertion_columns->hasColumnOrSubcolumn(GetColumnsOptions::All, read);
                    }))
                changed |= sent.insert(name).second;
        }
    }

    WriteBufferFromOwnString buf;
    bool first = true;
    for (const auto & column : columns)
    {
        if (!std::exchange(first, false))
            writeCString(", ", buf);
        writeBackQuotedString(column.name, buf);
        writeChar(' ', buf);
        writeString(column.type->getName(), buf);
        if (sent.contains(column.name))
        {
            writeCString(" DEFAULT ", buf);
            writeString(column.default_desc.expression->formatWithSecretsOneLine(), buf);
        }
    }
    return buf.str();
}

}
