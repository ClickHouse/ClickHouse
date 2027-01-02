#include <Compression/CompressionCodecQuantized.h>
#include <Compression/CompressionFactory.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <Analyzer/MatcherNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Planner/PlannerContext.h>
#include <Planner/CollectTableExpressionData.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/addTypeConversionToAST.h>
#include <Interpreters/ExpressionContainsColumnMatcher.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/RenameColumnVisitor.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/QueryConstructionSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/Statistics/Statistics.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageView.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageDummy.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTProjectionSelectQuery.h>
#include <Parsers/ASTStatisticsDeclaration.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Storages/AlterCommands.h>
#include <Storages/StorageFactory.h>
#include <Storages/SubcolumnCodecs.h>
#include <Storages/IndicesDescription.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ProjectionIndex/ProjectionIndexCommitOrder.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>
#include <Common/quoteString.h>
#include <Common/randomSeed.h>

#include <map>
#include <ranges>
#include <set>
#include <tuple>
#include <utility>
#include <vector>

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsBool enable_json_lazy_type_hints;
    extern const SettingsBool allow_metadata_only_named_tuple_alter;
    extern const SettingsBool allow_default_expressions_that_always_fail;
    extern const SettingsBool allow_reserved_column_names;
    extern const SettingsBool allow_statistics;
    extern const SettingsBool allow_suspicious_codecs;
    extern const SettingsBool allow_suspicious_ttl_expressions;
    extern const SettingsBool enable_subcolumn_codecs;
    extern const SettingsBool flatten_nested;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_STATISTICS;
    extern const int INCORRECT_QUERY;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int NO_SUCH_PROJECTION_IN_TABLE;
    extern const int LOGICAL_ERROR;
    extern const int DUPLICATE_COLUMN;
    extern const int NOT_IMPLEMENTED;
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
    extern const int CANNOT_CONVERT_TYPE;
    extern const int ILLEGAL_SYNTAX_FOR_DATA_TYPE;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_IDENTIFIER;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
    extern const MergeTreeSettingsBool add_minmax_index_for_numeric_columns;
    extern const MergeTreeSettingsBool add_minmax_index_for_string_columns;
    extern const MergeTreeSettingsBool add_minmax_index_for_temporal_columns;
    extern const MergeTreeSettingsBool add_minmax_index_for_block_number_column;
    extern const MergeTreeSettingsBool add_minmax_index_for_block_offset_column;
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
}

namespace
{

/// The `ALIAS` columns that the expressions evaluated on insert (`DEFAULT`, `MATERIALIZED`, `EPHEMERAL`) use, directly or
/// through other `ALIAS` columns. Such an `ALIAS` is expanded on insert, where the `EPHEMERAL` columns are visible, while
/// on read a name of an `EPHEMERAL` column in it means the stored subcolumn of the same name. The names are matched
/// without analysis, so the result can have extra columns.
NameSet getAliasesUsedOnInsert(const ColumnsDescription & columns)
{
    NameSet aliases;
    for (const auto & column : columns)
        if (column.default_desc.kind == ColumnDefaultKind::Alias && column.default_desc.expression)
            aliases.insert(column.name);

    NameSet result;
    if (aliases.empty())
        return result;

    VectorWithMemoryTracking<const IAST *> to_visit;
    for (const auto & column : columns)
        if (column.default_desc.kind != ColumnDefaultKind::Alias && column.default_desc.expression)
            to_visit.push_back(column.default_desc.expression.get());

    while (!to_visit.empty())
    {
        const IAST * expression = to_visit.back();
        to_visit.pop_back();
        IdentifierNameSet identifiers;
        expression->collectIdentifierNames(identifiers);
        for (const auto & identifier : identifiers)
        {
            for (const auto & alias : aliases)
            {
                if (result.contains(alias))
                    continue;
                if (identifier == alias || (identifier.size() > alias.size() && identifier.starts_with(alias) && identifier[alias.size()] == '.'))
                {
                    result.insert(alias);
                    to_visit.push_back(columns.get(alias).default_desc.expression.get());
                }
            }
        }
    }
    return result;
}

/// Whether the two names name one setting: a `MergeTree` or a `DataLakeStorageSettings` setting can have several names.
bool isSameSetting(const String & left, const String & right)
{
    auto resolve = [](const String & name)
    {
        if (MergeTreeSettings::hasBuiltin(name))
            return MergeTreeSettings::resolveName(name);
        if (DataLakeStorageSettings::hasBuiltin(name))
            return DataLakeStorageSettings::resolveName(name);
        return std::string_view(name);
    };
    return resolve(left) == resolve(right);
}

/// Removes the settings with the given names from the `SETTINGS` clause of a table definition.
/// With `settings_defaults` (a `MergeTree` engine), a reset immutable setting stays stated with its default,
/// as every `MergeTree` definition states it.
void resetSettings(
    SettingsChanges & settings_from_storage, const std::set<String> & settings_resets, const MergeTreeSettings * settings_defaults)
{
    for (const auto & setting_name : settings_resets)
    {
        auto same_setting = [&setting_name](const SettingChange & c) { return isSameSetting(c.name, setting_name); };
        auto it = std::remove_if(settings_from_storage.begin(), settings_from_storage.end(), same_setting);

        if (it != settings_from_storage.end())
        {
            settings_from_storage.erase(it, settings_from_storage.end());
        }
        else
        {
            /// Intentionally ignore if there is no such setting name
            LOG_TEST(getLogger("AlterCommands"), "No such setting name {}, will ignore", setting_name);
        }
    }

    if (settings_defaults)
        settings_defaults->addImmutableSettingsIfAbsent(settings_from_storage);
}

/// Splits a parsed `SETTINGS` clause into changes and resets.
/// The parser keeps `name = DEFAULT` entries apart from `changes`, and such an entry means a reset.
void parseSettingsChangesAndResets(const ASTSetQuery & set_query, SettingsChanges & settings_changes, std::set<String> & settings_resets)
{
    settings_changes = set_query.changes;

    for (const auto & setting_name : set_query.default_settings)
    {
        auto same_setting = [&setting_name](const SettingChange & c) { return isSameSetting(c.name, setting_name); };
        if (std::ranges::any_of(settings_changes, same_setting))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting {} is both modified and reset in one command", backQuote(setting_name));

        auto insertion = settings_resets.emplace(setting_name);
        if (!insertion.second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate setting name {}", backQuote(setting_name));
    }
}

/// Rebuilds the implicit minmax indices from the `SETTINGS` clause. A setting dropped from it falls
/// back to `settings_defaults`, the engine's config defaults. Engines without implicit indices pass none.
void refreshSettingsDerivedMetadata(
    StorageInMemoryMetadata & metadata, const MergeTreeSettings * settings_defaults, ContextPtr context)
{
    if (!settings_defaults)
        return;

    MergeTreeSettings effective_settings = *settings_defaults;
    SettingsChanges builtin_changes;
    const auto settings_changes_ast = metadata.getSettingsChanges();
    for (const auto & change : settings_changes_ast->as<ASTSetQuery &>().changes)
    {
        if (MergeTreeSettings::hasBuiltin(change.name))
            builtin_changes.push_back(change);
    }
    /// Only the implicit-index settings below are read here, and this runs before the statement is
    /// known to be allowed, so the `disk` setting is left unresolved rather than creating the disk.
    effective_settings.applyChangesLeavingDiskUnresolved(builtin_changes);

    metadata.add_minmax_index_for_numeric_columns = effective_settings[MergeTreeSetting::add_minmax_index_for_numeric_columns];
    metadata.add_minmax_index_for_string_columns = effective_settings[MergeTreeSetting::add_minmax_index_for_string_columns];
    metadata.add_minmax_index_for_temporal_columns = effective_settings[MergeTreeSetting::add_minmax_index_for_temporal_columns];
    metadata.add_minmax_index_for_block_number_column
        = effective_settings[MergeTreeSetting::add_minmax_index_for_block_number_column] && effective_settings[MergeTreeSetting::enable_block_number_column];
    metadata.add_minmax_index_for_block_offset_column
        = effective_settings[MergeTreeSetting::add_minmax_index_for_block_offset_column] && effective_settings[MergeTreeSetting::enable_block_offset_column];

    for (const auto & column : metadata.columns)
    {
        metadata.dropImplicitIndicesForColumn(column.name);
        metadata.addImplicitIndicesForColumn(column, context);
    }
    metadata.dropImplicitIndicesForVirtualColumns();
    metadata.addImplicitIndicesForVirtualColumns(context);
}

AlterCommand::RemoveProperty removePropertyFromString(const String & property)
{
    if (property.empty())
        return AlterCommand::RemoveProperty::NO_PROPERTY;
    if (property == "DEFAULT")
        return AlterCommand::RemoveProperty::DEFAULT;
    if (property == "MATERIALIZED")
        return AlterCommand::RemoveProperty::MATERIALIZED;
    if (property == "ALIAS")
        return AlterCommand::RemoveProperty::ALIAS;
    if (property == "COMMENT")
        return AlterCommand::RemoveProperty::COMMENT;
    if (property == "CODEC")
        return AlterCommand::RemoveProperty::CODEC;
    if (property == "TTL")
        return AlterCommand::RemoveProperty::TTL;
    if (property == "SETTINGS")
        return AlterCommand::RemoveProperty::SETTINGS;

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot remove unknown property '{}'", property);
}

DataTypePtr tryCreateAddToEnumType(const ASTPtr & type_ast, bool is_enum16)
{
    if (!type_ast || !type_ast->as<ASTExpressionList>())
         return {};

    /// A copy, because `createEnumAdd` numbers the implicit elements in place and `prepare` can run again on this command.
    return createEnumAdd(type_ast->clone(), is_enum16);
}

/// Apply the trailing `NULL` / `NOT NULL` column modifier, mirroring the logic in
/// InterpreterCreateQuery so that ALTER ADD/MODIFY COLUMN behaves like CREATE TABLE.
void applyNullModifier(DataTypePtr & data_type, const ASTColumnDeclaration & ast_col_decl, bool stored_definition)
{
    const auto & null_modifier = ast_col_decl.null_modifier;
    if (!null_modifier)
        return;
    if (data_type->isNullable())
        throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_DATA_TYPE, "Can't use [NOT] NULL modifier with Nullable type");
    if (!*null_modifier)
        return;
    /// A stored `T NULL` is read like a stored `Nullable(T)`.
    if (stored_definition)
        data_type = getStoredDataType(makeASTDataType("Nullable", ast_col_decl.getType()));
    else
        data_type = makeNullable(data_type);
}

/// A column declaration can syntactically carry more modifiers than `AlterCommand` transfers into
/// `ColumnDescription`. Reject the ones ALTER cannot apply instead of silently dropping them.
void checkColumnDeclarationIsSupportedByAlter(const ASTColumnDeclaration & ast_col_decl, std::string_view alter_name)
{
    if (ast_col_decl.getCollation())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot support collation in ALTER TABLE ... {}", alter_name);
    if (ast_col_decl.primary_key_specifier)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot specify PRIMARY KEY in ALTER TABLE ... {}. The primary key can only be defined when the table is created",
            alter_name);
}

}

std::optional<AlterCommand> AlterCommand::parse(const ASTAlterCommand * command_ast, bool stored_definition)
{
    const auto get_data_type = [&](const ASTPtr & type_ast)
    {
        return stored_definition ? getStoredDataType(type_ast) : DataTypeFactory::instance().get(type_ast);
    };

    if (command_ast->type == ASTAlterCommand::ADD_COLUMN)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::ADD_COLUMN;

        const auto & ast_col_decl = command_ast->col_decl->as<ASTColumnDeclaration &>();
        checkColumnDeclarationIsSupportedByAlter(ast_col_decl, "ADD COLUMN");

        command.column_name = ast_col_decl.name;
        if (ast_col_decl.getType())
        {
            command.data_type = get_data_type(ast_col_decl.getType());
            applyNullModifier(command.data_type, ast_col_decl, stored_definition);
            /// A stored column has to spell its state version out in the metadata the same way
            /// `CREATE TABLE` does (see `InterpreterCreateQuery::getColumnType`): an unversioned
            /// name in stored metadata denotes the layout from before the function became versioned.
            pinCurrentStateVersionToAggregateFunctions(command.data_type);
        }
        if (ast_col_decl.getDefaultExpression())
        {
            command.default_kind = toColumnDefaultKind(ast_col_decl.default_specifier);
            command.default_expression = ast_col_decl.getDefaultExpression();
        }

        if (const auto comment = ast_col_decl.getComment())
        {
            const auto & ast_comment = typeid_cast<ASTLiteral &>(*comment);
            command.comment = ast_comment.value.safeGet<String>();
        }

        if (ast_col_decl.getCodec())
        {
            if (ast_col_decl.default_specifier == ColumnDefaultSpecifier::Alias)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot specify codec for column type ALIAS");
            command.codec = ast_col_decl.getCodec();
        }
        if (command_ast->column)
            command.after_column = getIdentifierName(command_ast->column);

        if (ast_col_decl.getTTL())
            command.ttl = ast_col_decl.getTTL();

        if (ast_col_decl.getSettings())
            command.settings_changes = ast_col_decl.getSettings()->as<ASTSetQuery &>().changes;

        if (ast_col_decl.getStatisticsDesc())
            command.column_statistics_decl = ast_col_decl.getStatisticsDesc()->clone();

        command.first = command_ast->first;
        command.if_not_exists = command_ast->if_not_exists;

        return command;
    }
    if (command_ast->type == ASTAlterCommand::DROP_COLUMN)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::DROP_COLUMN;
        command.column_name = getIdentifierName(command_ast->column);
        command.if_exists = command_ast->if_exists;
        if (command_ast->clear_column)
            command.clear = true;

        if (command_ast->partition)
            command.partition = command_ast->partition->clone();
        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_COLUMN)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::MODIFY_COLUMN;

        const auto & ast_col_decl = command_ast->col_decl->as<ASTColumnDeclaration &>();
        checkColumnDeclarationIsSupportedByAlter(ast_col_decl, "MODIFY COLUMN");

        command.column_name = ast_col_decl.name;
        command.to_remove = removePropertyFromString(command_ast->remove_property);

        if (ast_col_decl.getType())
        {
            command.data_type = get_data_type(ast_col_decl.getType());
            applyNullModifier(command.data_type, ast_col_decl, stored_definition);
            /// Deliberately NOT pinning the current state version here, unlike ADD COLUMN above.
            /// `DataTypeAggregateFunction::equals` ignores the state version, so a version change is
            /// a metadata-only conversion (`isMetadataOnlyConversion`) and the existing parts keep
            /// the older layout. A rewrite could not repair them either: a version 0 state does not
            /// carry its skip degree, so deserializing and re-serializing it as version 1 would only
            /// record a skip degree of 0. Pinning would therefore make the metadata claim a layout the
            /// stored data does not have. `MODIFY COLUMN` keeps whatever version the user spells out,
            /// so a column can still be moved to the current layout for future writes explicitly, with
            /// `MODIFY COLUMN ... AggregateFunction(1, quantileDeterministic, ...)`.
        }

        if (ast_col_decl.getDefaultExpression())
        {
            command.default_kind = toColumnDefaultKind(ast_col_decl.default_specifier);
            command.default_expression = ast_col_decl.getDefaultExpression();
            command.ephemeral_default = ast_col_decl.ephemeral_default;
        }

        if (const auto comment = ast_col_decl.getComment())
        {
            const auto & ast_comment = comment->as<ASTLiteral &>();
            command.comment.emplace(ast_comment.value.safeGet<String>());
        }

        if (ast_col_decl.getTTL())
            command.ttl = ast_col_decl.getTTL();

        if (ast_col_decl.getCodec())
            command.codec = ast_col_decl.getCodec();

        if (ast_col_decl.getSettings())
            parseSettingsChangesAndResets(
                ast_col_decl.getSettings()->as<ASTSetQuery &>(), command.settings_changes, command.settings_resets);

        if (ast_col_decl.getStatisticsDesc())
            command.column_statistics_decl = ast_col_decl.getStatisticsDesc()->clone();

        /// At most only one of ast_col_decl.settings or command_ast->settings_changes is non-null
        if (command_ast->settings_changes)
        {
            parseSettingsChangesAndResets(
                command_ast->settings_changes->as<ASTSetQuery &>(), command.settings_changes, command.settings_resets);
            command.append_column_setting = true;
        }

        if (command_ast->settings_resets)
        {
            for (const ASTPtr & identifier_ast : command_ast->settings_resets->children)
            {
                const auto & identifier = identifier_ast->as<ASTIdentifier &>();
                command.settings_resets.emplace(identifier.name());
            }
        }

        if (command_ast->add_enum_values)
            command.add_enum_values = command_ast->add_enum_values;

        if (command_ast->column)
            command.after_column = getIdentifierName(command_ast->column);

        command.first = command_ast->first;
        command.if_exists = command_ast->if_exists;

        return command;
    }
    if (command_ast->type == ASTAlterCommand::COMMENT_COLUMN)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = COMMENT_COLUMN;
        command.column_name = getIdentifierName(command_ast->column);
        const auto & ast_comment = command_ast->comment->as<ASTLiteral &>();
        command.comment = ast_comment.value.safeGet<String>();
        command.if_exists = command_ast->if_exists;
        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_COMMENT)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = COMMENT_TABLE;
        const auto & ast_comment = command_ast->comment->as<ASTLiteral &>();
        command.comment = ast_comment.value.safeGet<String>();
        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_DATABASE_COMMENT)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = MODIFY_DATABASE_COMMENT;
        const auto & ast_comment = command_ast->comment->as<ASTLiteral &>();
        command.comment = ast_comment.value.safeGet<String>();
        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_ORDER_BY)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::MODIFY_ORDER_BY;
        command.order_by = command_ast->order_by->clone();
        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_SAMPLE_BY)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::MODIFY_SAMPLE_BY;
        command.sample_by = command_ast->sample_by->clone();
        return command;
    }
    if (command_ast->type == ASTAlterCommand::REMOVE_SAMPLE_BY)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::REMOVE_SAMPLE_BY;
        return command;
    }
    if (command_ast->type == ASTAlterCommand::ADD_INDEX)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.index_decl = command_ast->index_decl->clone();
        command.type = AlterCommand::ADD_INDEX;

        const auto & ast_index_decl = command_ast->index_decl->as<ASTIndexDeclaration &>();

        command.index_name = ast_index_decl.name;

        if (command_ast->index)
            command.after_index_name = command_ast->index->as<ASTIdentifier &>().name();

        command.if_not_exists = command_ast->if_not_exists;
        command.first = command_ast->first;

        return command;
    }
    if (command_ast->type == ASTAlterCommand::ADD_STATISTICS)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.statistics_decl = command_ast->statistics_decl->clone();
        command.type = AlterCommand::ADD_STATISTICS;

        const auto & ast_stat_decl = command_ast->statistics_decl->as<ASTStatisticsDeclaration &>();

        command.statistics_columns = ast_stat_decl.getColumnNames();
        command.statistics_types = ast_stat_decl.getTypeNames();
        command.if_not_exists = command_ast->if_not_exists;

        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_STATISTICS)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.statistics_decl = command_ast->statistics_decl->clone();
        command.type = AlterCommand::MODIFY_STATISTICS;

        const auto & ast_stat_decl = command_ast->statistics_decl->as<ASTStatisticsDeclaration &>();

        command.statistics_columns = ast_stat_decl.getColumnNames();
        command.statistics_types = ast_stat_decl.getTypeNames();
        command.if_not_exists = command_ast->if_not_exists;

        return command;
    }
    if (command_ast->type == ASTAlterCommand::ADD_CONSTRAINT)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.constraint_decl = command_ast->constraint_decl->clone();
        command.type = AlterCommand::ADD_CONSTRAINT;

        const auto & ast_constraint_decl = command_ast->constraint_decl->as<ASTConstraintDeclaration &>();

        command.constraint_name = ast_constraint_decl.name;

        command.if_not_exists = command_ast->if_not_exists;

        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_CONSTRAINT)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.constraint_decl = command_ast->constraint_decl->clone();
        command.type = AlterCommand::MODIFY_CONSTRAINT;

        const auto & ast_constraint_decl = command_ast->constraint_decl->as<ASTConstraintDeclaration &>();

        command.constraint_name = ast_constraint_decl.name;

        command.if_exists = command_ast->if_exists;

        return command;
    }
    if (command_ast->type == ASTAlterCommand::ADD_PROJECTION)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.projection_decl = command_ast->projection_decl->clone();
        command.type = AlterCommand::ADD_PROJECTION;

        const auto & ast_projection_decl = command_ast->projection_decl->as<ASTProjectionDeclaration &>();

        command.projection_name = ast_projection_decl.name;

        if (command_ast->projection)
            command.after_projection_name = command_ast->projection->as<ASTIdentifier &>().name();

        command.first = command_ast->first;
        command.if_not_exists = command_ast->if_not_exists;

        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_PROJECTION)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.projection_decl = command_ast->projection_decl->clone();
        command.type = AlterCommand::MODIFY_PROJECTION;

        const auto & ast_projection_decl = command_ast->projection_decl->as<ASTProjectionDeclaration &>();

        command.projection_name = ast_projection_decl.name;
        command.if_exists = command_ast->if_exists;

        return command;
    }
    if (command_ast->type == ASTAlterCommand::DROP_CONSTRAINT)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.if_exists = command_ast->if_exists;
        command.type = AlterCommand::DROP_CONSTRAINT;
        command.constraint_name = command_ast->constraint->as<ASTIdentifier &>().name();

        return command;
    }
    if (command_ast->type == ASTAlterCommand::DROP_INDEX)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::DROP_INDEX;
        command.index_name = command_ast->index->as<ASTIdentifier &>().name();
        command.if_exists = command_ast->if_exists;
        if (command_ast->clear_index)
            command.clear = true;

        if (command_ast->partition)
            command.partition = command_ast->partition->clone();

        return command;
    }
    if (command_ast->type == ASTAlterCommand::DROP_STATISTICS)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::DROP_STATISTICS;

        if (command_ast->statistics_decl)
        {
            command.statistics_decl = command_ast->statistics_decl->clone();

            const auto & ast_stat_decl = command_ast->statistics_decl->as<ASTStatisticsDeclaration &>();
            command.statistics_columns = ast_stat_decl.getColumnNames();
        }

        command.if_exists = command_ast->if_exists;
        command.clear = command_ast->clear_statistics;

        if (command_ast->partition)
            command.partition = command_ast->partition->clone();

        return command;
    }
    if (command_ast->type == ASTAlterCommand::DROP_PROJECTION)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::DROP_PROJECTION;
        command.projection_name = command_ast->projection->as<ASTIdentifier &>().name();
        command.if_exists = command_ast->if_exists;
        if (command_ast->clear_projection)
            command.clear = true;

        if (command_ast->partition)
            command.partition = command_ast->partition->clone();

        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_TTL)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::MODIFY_TTL;
        command.ttl = command_ast->ttl->clone();
        return command;
    }
    if (command_ast->type == ASTAlterCommand::REMOVE_TTL)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::REMOVE_TTL;
        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_SETTING)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::MODIFY_SETTING;
        parseSettingsChangesAndResets(command_ast->settings_changes->as<ASTSetQuery &>(), command.settings_changes, command.settings_resets);
        command.on_local_group = command_ast->on_local_group;
        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_DATABASE_SETTING)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::MODIFY_DATABASE_SETTING;
        const auto & set_query = command_ast->settings_changes->as<ASTSetQuery &>();
        /// Databases have no `RESET SETTING`: an engine applies only the changes, so the reset would be
        /// silently dropped and would also skip the engine checks on the setting it removes.
        if (!set_query.default_settings.empty())
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Cannot reset setting {}: ALTER DATABASE does not support resetting a setting to DEFAULT",
                backQuote(set_query.default_settings.front()));
        command.settings_changes = set_query.changes;
        return command;
    }
    if (command_ast->type == ASTAlterCommand::RESET_SETTING)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::RESET_SETTING;
        for (const ASTPtr & identifier_ast : command_ast->settings_resets->children)
        {
            const auto & identifier = identifier_ast->as<ASTIdentifier &>();
            auto insertion = command.settings_resets.emplace(identifier.name());
            if (!insertion.second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate setting name {}", backQuote(identifier.name()));
        }
        command.on_local_group = command_ast->on_local_group;
        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_QUERY)
    {
        /// Query-construction settings (`select`/`filter`/`order`/`sort`/`limit`/`offset`/`page`) shape a
        /// result via derived-table wrapping during direct execution; a stored materialized view query
        /// cannot support them equivalently (same reasons as the `CREATE VIEW` guard in
        /// InterpreterCreateQuery::createTable). Reject them here too — including when nested in a
        /// subquery's own `SETTINGS` — so `ALTER TABLE ... MODIFY QUERY` cannot bypass that guard.
        if (hasConstructionSettings(*command_ast->select))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Query-construction settings (`select`/`filter`/`order`/`sort`/`limit`/`offset`/`page`) "
                "are not supported in a materialized view definition. Specify them on the query that reads the view instead.");

        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::MODIFY_QUERY;
        command.select = command_ast->select->clone();
        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_REFRESH)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::MODIFY_REFRESH;
        command.refresh = command_ast->refresh->ptr();
        return command;
    }
    if (command_ast->type == ASTAlterCommand::RENAME_COLUMN)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::RENAME_COLUMN;
        command.column_name = command_ast->column->as<ASTIdentifier &>().name();
        command.rename_to = command_ast->rename_to->as<ASTIdentifier &>().name();
        command.if_exists = command_ast->if_exists;
        return command;
    }
    if (command_ast->type == ASTAlterCommand::MODIFY_SQL_SECURITY)
    {
        AlterCommand command;
        command.ast = command_ast->clone();
        command.type = AlterCommand::MODIFY_SQL_SECURITY;
        command.sql_security = command_ast->sql_security->clone();
        return command;
    }

    return {};
}


/// The exact set of columns an ADD COLUMN command materializes: flatten_nested expansion plus the
/// IF NOT EXISTS existence filter. Shared by AlterCommand::apply and AlterCommands::validate so both
/// model the identical schema (an earlier drift here caused apply/validate to disagree on nested adds).
/// Returns empty when the command is a whole-command no-op (IF NOT EXISTS and the column already exists).
static std::vector<ColumnDescription> columnsAddedByAlter(
    const ColumnsDescription & existing_columns,
    ColumnDescription column,
    ContextPtr context,
    bool if_not_exists,
    bool share_nested_offsets)
{
    /// An exact `column_name` match is always a whole-command no-op; the `n`/`n.*` nested equivalence
    /// (`hasNested`) is only "exists" when share_nested_offsets is enabled, matching prepare()/validate().
    if (if_not_exists
        && (existing_columns.has(column.name)
            || (share_nested_offsets && existing_columns.hasNested(column.name))))
        return {};

    std::vector<ColumnDescription> columns_to_add;
    if (context->getSettingsRef()[Setting::flatten_nested])
    {
        StorageInMemoryMetadata temporary_metadata;
        temporary_metadata.columns.add(column, /*after_column*/ "", /*first*/ true);
        temporary_metadata.columns.flattenNested();

        for (const auto & col : temporary_metadata.columns.getAll())
            columns_to_add.push_back(temporary_metadata.columns.get(col.name));
    }
    else
    {
        columns_to_add.push_back(std::move(column));
    }

    /// Skip only the EXACT transformed names that already exist (not an `n.*` prefix), so a repeated
    /// flattened `n.a` add is a no-op while a genuinely new distinct column is never dropped.
    if (if_not_exists)
        std::erase_if(columns_to_add, [&](const ColumnDescription & c) { return existing_columns.has(c.name); });

    return columns_to_add;
}


std::optional<AlterCommand> AlterCommand::extractSettingsResets()
{
    if (type != MODIFY_SETTING || settings_resets.empty())
        return {};

    if (settings_changes.empty())
    {
        type = RESET_SETTING;
        return {};
    }

    AlterCommand reset_command;
    reset_command.ast = ast;
    reset_command.type = RESET_SETTING;
    reset_command.on_local_group = on_local_group;
    reset_command.settings_resets = std::move(settings_resets);
    settings_resets.clear();
    return reset_command;
}


void AlterCommand::apply(
    StorageInMemoryMetadata & metadata,
    ContextPtr context,
    bool share_nested_offsets,
    const ColumnsDescription * columns_before_alter,
    const MergeTreeSettings * settings_defaults) const
{
    /// Helper function for column existence check with IF EXISTS
    auto should_skip_column_operation = [&](const String & name) -> bool {
        return if_exists && !metadata.columns.has(name);
    };

    /// validate() screens these column names too, but against a model that tracks only ADD/DROP/MODIFY/RENAME
    /// COLUMN - not MODIFY QUERY, which replaces a materialized view's columns with its new query's output.
    auto skip_absent_column_or_fail = [&](std::string_view action, const String & name) -> bool
    {
        if (should_skip_column_operation(name))
            return true;
        if (metadata.columns.has(name))
            return false;

        auto message = PreformattedMessage::create("Wrong column name. Cannot find column {} to {}", backQuote(name), action);
        metadata.columns.appendHintsMessage(message.text, name);
        throw Exception(std::move(message), ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK);
    };

    if (type == ADD_COLUMN)
    {
        ColumnDescription column(column_name, data_type);
        if (default_expression)
        {
            column.default_desc.kind = default_kind;
            column.default_desc.expression = default_expression;
        }
        if (comment)
            column.comment = *comment;

        if (codec)
            column.codec = CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(codec, data_type, CodecValidationSettings::trusted());

        column.ttl = ttl;

        if (!settings_changes.empty())
        {
            MergeTreeColumnSettings::validate(settings_changes);
            column.settings = settings_changes;
        }

        /// The declared statistics are transferred like in CREATE (the types are validated against the
        /// column data type by the storage in `checkAlterIsPossible`).
        if (column_statistics_decl)
            column.statistics = ColumnStatisticsDescription::fromStatisticsDescriptionAST(column_statistics_decl, column_name, data_type);

        /// The exact columns this ADD materializes (flatten_nested expansion + IF NOT EXISTS filter).
        /// Empty means a whole-command no-op. validate() advances its snapshot with the same set so
        /// apply() and validate() never disagree on what a (nested) ADD introduces.
        auto columns_to_add = columnsAddedByAlter(metadata.columns, column, context, if_not_exists, share_nested_offsets);
        if (columns_to_add.empty())
            return;

        if (!after_column.empty() || first)
        {
            for (const auto & col : columns_to_add | std::views::reverse)
                metadata.columns.add(col, after_column, first);
        }
        else
        {
            for (const auto & col : columns_to_add)
                metadata.columns.add(col, after_column, first);
        }

        metadata.addImplicitIndicesForColumn(column, context);
    }
    else if (type == DROP_COLUMN)
    {
        /// The table keeps the virtual columns, and so their implicit indices.
        if (isClearOfBlockColumns(metadata))
            return;

        metadata.dropImplicitIndicesForColumn(column_name);

        /// Otherwise just clear data on disk
        if (!clear && !partition)
        {
            if (should_skip_column_operation(column_name))
                return;
            metadata.columns.remove(column_name);
        }
    }
    else if (type == MODIFY_COLUMN)
    {
        /// `prepare` resolves a subcolumn against the columns before the ALTER. A subcolumn of a column that a previous
        /// command of the same ALTER adds or changes the type of is resolved here, against the columns so far.
        String target_column = column_name;
        String target_subcolumn = subcolumn_name;
        if (target_subcolumn.empty() && !metadata.columns.has(column_name))
        {
            if (auto subcolumn = metadata.columns.tryGetSubcolumn(column_name))
            {
                target_column = subcolumn->getNameInStorage();
                target_subcolumn = subcolumn->getSubcolumnName();
            }
        }

        if (skip_absent_column_or_fail("modify", target_column))
            return;
        metadata.columns.modify(target_column, after_column, first, [&](ColumnDescription & column)
        {
            /// The result is validated by `validateColumnCodecs` after all commands are applied.
            if (!target_subcolumn.empty())
            {
                if (to_remove == RemoveProperty::CODEC)
                    column.subcolumn_codecs.erase(target_subcolumn);
                else if (to_remove == RemoveProperty::NO_PROPERTY && codec)
                    column.subcolumn_codecs.set(target_subcolumn, codec);
                else
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Only CODEC can be modified or removed for subcolumn {} of column {}",
                        backQuote(target_subcolumn), backQuote(target_column));
                return;
            }

            if (to_remove == RemoveProperty::DEFAULT
                || to_remove == RemoveProperty::MATERIALIZED
                || to_remove == RemoveProperty::ALIAS)
            {
                column.default_desc = ColumnDefault{};
            }
            else if (to_remove == RemoveProperty::CODEC)
            {
                column.codec.reset();
            }
            else if (to_remove == RemoveProperty::COMMENT)
            {
                column.comment = String{};
            }
            else if (to_remove == RemoveProperty::TTL)
            {
                column.ttl.reset();
            }
            else if (to_remove == RemoveProperty::SETTINGS)
            {
                column.settings.clear();
            }
            else
            {
                if (codec)
                    column.codec = CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(
                        codec, data_type ? data_type : column.type, CodecValidationSettings::trusted());

                if (comment)
                    column.comment = *comment;

                if (ttl)
                    column.ttl = ttl;

                if (data_type)
                {
                    if (!isSecondaryDDLReplay(context))
                    {
                        /// The custom name is on the outer type (also when it is `Nullable`) or on the type inside `Nullable`,
                        /// and the new type is built without it.
                        const auto is_simple_aggregate_function = [](const DataTypePtr & checked_type)
                        { return dynamic_cast<const DataTypeCustomSimpleAggregateFunction *>(checked_type->getCustomName()) != nullptr; };
                        if (add_enum_values
                            && (is_simple_aggregate_function(column.type) || is_simple_aggregate_function(removeNullable(column.type))))
                            throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE,
                                "Cannot add enum values to column {} of type {}: the new type would be a plain Enum without the "
                                "SimpleAggregateFunction. Use MODIFY COLUMN with the full type instead",
                                backQuote(target_column), column.type->getName());
                        if (!haveSameSimpleAggregateFunctions(column.type, data_type))
                            throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE,
                                "Cannot change column {} from {} to {}: the stored values are aggregated by the SimpleAggregateFunction "
                                "functions of the current type, so these functions, their parameters and the aggregated tuple elements "
                                "cannot change",
                                backQuote(target_column), column.type->getName(), data_type->getName());
                    }
                    column.type = data_type;
                    /// Update statistics data type to match the new column type
                    if (!column.statistics.empty())
                        column.statistics.data_type = data_type;
                    /// The type changed, so assume that implicit indices may change too
                    metadata.dropImplicitIndicesForColumn(column_name);
                    metadata.addImplicitIndicesForColumn(column, context);
                }

                /// The declared statistics replace the explicit statistics of the column, like the other
                /// declared properties (implicit statistics from `auto_statistics_types` are re-added by
                /// the storage). The types are validated by the storage in `checkAlterIsPossible`.
                if (column_statistics_decl)
                    column.statistics = ColumnStatisticsDescription::fromStatisticsDescriptionAST(column_statistics_decl, column_name, column.type);

                if (!settings_changes.empty())
                {
                    MergeTreeColumnSettings::validate(settings_changes);
                    if (append_column_setting)
                        for (const auto & change : settings_changes)
                            column.settings.setSetting(change.name, change.value);
                    else
                        column.settings = settings_changes;
                }

                if (!settings_resets.empty())
                {
                    for (const auto & setting : settings_resets)
                        column.settings.removeSetting(setting);
                }

                /// Restating the type is not a default decision, so the column keeps the default it
                /// currently has. Removals are handled by the `to_remove` branches above.
                if (default_expression)
                {
                    column.default_desc.kind = default_kind;
                    column.default_desc.expression = default_expression;
                    column.default_desc.ephemeral_default = ephemeral_default;
                }
            }
        });

    }
    else if (type == MODIFY_ORDER_BY)
    {
        auto & sorting_key = metadata.sorting_key;
        auto & primary_key = metadata.primary_key;
        if (primary_key.definition_ast == nullptr && sorting_key.definition_ast != nullptr)
        {
            /// Primary and sorting key become independent after this ALTER so
            /// we have to save the old ORDER BY expression as the new primary
            /// key.
            primary_key = KeyDescription::getKeyFromAST(sorting_key.definition_ast, metadata.columns, metadata.virtuals, context);
        }

        /// An expression added to the sorting key may use only the columns (and their subcolumns) added by
        /// the same ALTER - see `MergeTreeData::checkProperties` - so for a typo in it only those are
        /// suggested: an existing column or a virtual one would pass the analysis and fail that check.
        std::optional<Names> hint_columns;
        if (columns_before_alter)
        {
            hint_columns.emplace();
            for (const auto & column : metadata.columns.get(GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns()))
                if (!columns_before_alter->hasColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column.name))
                    hint_columns->push_back(column.name);
        }

        /// Recalculate key with new order_by expression.
        sorting_key.recalculateWithNewAST(order_by, metadata.columns, metadata.virtuals, context, hint_columns);
    }
    else if (type == MODIFY_SAMPLE_BY)
    {
        metadata.sampling_key.recalculateWithNewAST(sample_by, metadata.columns, metadata.virtuals, context);
    }
    else if (type == REMOVE_SAMPLE_BY)
    {
        metadata.sampling_key = {};
    }
    else if (type == COMMENT_COLUMN)
    {
        if (skip_absent_column_or_fail("comment", column_name))
            return;

        metadata.columns.modify(column_name,
            [&](ColumnDescription & column)
            {
                column.comment = *comment;
            });
    }
    else if (type == COMMENT_TABLE)
    {
        metadata.comment = *comment;
    }
    else if (type == ADD_INDEX)
    {
        if (std::any_of(
                metadata.secondary_indices.cbegin(),
                metadata.secondary_indices.cend(),
                [this](const auto & index)
                {
                    return index.name == index_name;
                }))
        {
            if (if_not_exists)
                return;
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot add index {}: index with this name already exists", index_name);
        }


        auto using_auto_minmax_index =
               metadata.add_minmax_index_for_numeric_columns
            || metadata.add_minmax_index_for_string_columns
            || metadata.add_minmax_index_for_temporal_columns
            || metadata.add_minmax_index_for_block_number_column
            || metadata.add_minmax_index_for_block_offset_column;
        if (index_name.starts_with(IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX) && using_auto_minmax_index)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot add index {} because it uses a reserved index name", index_name);
        }

        auto insert_it = metadata.secondary_indices.end();

        /// insert the index in the beginning of the indices list
        if (first)
            insert_it = metadata.secondary_indices.begin();

        if (!after_index_name.empty())
        {
            insert_it = std::find_if(
                    metadata.secondary_indices.begin(),
                    metadata.secondary_indices.end(),
                    [this](const auto & index)
                    {
                        return index.name == after_index_name;
                    });

            if (insert_it == metadata.secondary_indices.end())
            {
                auto hints = metadata.secondary_indices.getHints(after_index_name);
                auto hints_string = !hints.empty() ? ", may be you meant: " + toString(hints) : "";
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong index name. Cannot find index {} to insert after{}",
                    backQuote(after_index_name), hints_string);
            }

            ++insert_it;
        }

        metadata.secondary_indices.emplace(
            insert_it,
            IndexDescription::getIndexFromAST(
                index_decl, metadata.columns, /* is_implicitly_created */ false, metadata.escape_index_filenames, context,
                /* validate_expressions = */ !isSecondaryDDLReplay(context)));
    }
    else if (type == DROP_INDEX)
    {
        if (!partition && !clear)
        {
            auto erase_it = std::find_if(
                    metadata.secondary_indices.begin(),
                    metadata.secondary_indices.end(),
                    [this](const auto & index)
                    {
                        return index.name == index_name;
                    });

            if (erase_it == metadata.secondary_indices.end())
            {
                if (if_exists)
                    return;
                auto hints = metadata.secondary_indices.getHints(index_name);
                auto hints_string = !hints.empty() ? ", may be you meant: " + toString(hints) : "";
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong index name. Cannot find index {} to drop{}",
                    backQuote(index_name), hints_string);
            }

            metadata.secondary_indices.erase(erase_it);
        }
    }
    else if (type == ADD_STATISTICS)
    {
        for (const auto & statistics_column_name : statistics_columns)
        {
            if (!metadata.columns.has(statistics_column_name))
            {
                throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Cannot add statistics for column {}: this column is not found", statistics_column_name);
            }
        }

        auto stats_vec = ColumnStatisticsDescription::fromAST(statistics_decl, metadata.columns);
        for (const auto & [stats_column_name, stats] : stats_vec)
        {
            metadata.columns.modify(stats_column_name,
                [&](ColumnDescription & column) { column.statistics.merge(stats, column.name, column.type, if_not_exists); });
        }
    }
    else if (type == DROP_STATISTICS)
    {
        for (const auto & statistics_column_name : statistics_columns)
        {
            if (!metadata.columns.has(statistics_column_name)
                || metadata.columns.get(statistics_column_name).statistics.empty())
            {
                if (if_exists)
                    return;
                throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Wrong statistics name. Cannot find statistics {} to drop", backQuote(statistics_column_name));
            }

            if (!clear && !partition)
                metadata.columns.modify(statistics_column_name,
                    [&](ColumnDescription & column) { column.statistics.clear(); });
        }
    }
    else if (type == MODIFY_STATISTICS)
    {
        for (const auto & statistics_column_name : statistics_columns)
        {
            if (!metadata.columns.has(statistics_column_name))
            {
                throw Exception(ErrorCodes::ILLEGAL_STATISTICS, "Cannot modify statistics for column {}: this column is not found", statistics_column_name);
            }
        }

        auto stats_vec = ColumnStatisticsDescription::fromAST(statistics_decl, metadata.columns);
        for (const auto & [stats_column_name, stats] : stats_vec)
        {
            metadata.columns.modify(stats_column_name,
                [&](ColumnDescription & column) { column.statistics.assign(stats); });
        }
    }
    else if (type == ADD_CONSTRAINT)
    {
        auto constraints = metadata.constraints.getConstraints();
        if (std::any_of(
                constraints.cbegin(),
                constraints.cend(),
                [this](const ASTPtr & constraint_ast)
                {
                    return constraint_ast->as<ASTConstraintDeclaration &>().name == constraint_name;
                }))
        {
            if (if_not_exists)
                return;
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot add constraint {}: constraint with this name already exists",
                        constraint_name);
        }

        auto insert_it = constraints.end();
        constraints.emplace(insert_it, constraint_decl);
        metadata.constraints = ConstraintsDescription(constraints);
    }
    else if (type == DROP_CONSTRAINT)
    {
        auto constraints = metadata.constraints.getConstraints();
        auto erase_it = std::find_if(
            constraints.begin(),
            constraints.end(),
            [this](const ASTPtr & constraint_ast) { return constraint_ast->as<ASTConstraintDeclaration &>().name == constraint_name; });

        if (erase_it == constraints.end())
        {
            if (if_exists)
                return;
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong constraint name. Cannot find constraint `{}` to drop",
                    constraint_name);
        }
        constraints.erase(erase_it);
        metadata.constraints = ConstraintsDescription(constraints);
    }
    else if (type == MODIFY_CONSTRAINT)
    {
        auto constraints = metadata.constraints.getConstraints();
        auto modify_it = std::find_if(
            constraints.begin(),
            constraints.end(),
            [this](const ASTPtr & constraint_ast) { return constraint_ast->as<ASTConstraintDeclaration &>().name == constraint_name; });

        if (modify_it == constraints.end())
        {
            if (if_exists)
                return;
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Wrong constraint name. Cannot find constraint `{}` to modify",
                    constraint_name);
        }

        /// Replace the declaration in place so the constraint keeps its position.
        *modify_it = constraint_decl;
        metadata.constraints = ConstraintsDescription(constraints);
    }
    else if (type == ADD_PROJECTION)
    {
        auto projection = ProjectionDescription::getProjectionFromAST(
            projection_decl, metadata.columns, &metadata.partition_key, context, LoadingStrictnessLevel::CREATE);
        metadata.projections.add(std::move(projection), after_projection_name, first, if_not_exists);
    }
    else if (type == MODIFY_PROJECTION)
    {
        if (!metadata.projections.has(projection_name))
        {
            /// With `IF EXISTS` the whole command must be a no-op
            if (if_exists)
                return;

            throw Exception(
                ErrorCodes::NO_SUCH_PROJECTION_IN_TABLE,
                "There is no projection {} in table{}",
                projection_name,
                metadata.projections.getHintsMessage(projection_name));
        }

        /// create a new projection with the modified settings
        auto new_projection = ProjectionDescription::getProjectionFromAST(
            projection_decl, metadata.columns, &metadata.partition_key, context, LoadingStrictnessLevel::CREATE);

        /// Existing parts store projection data built from the query body, so only the `WITH SETTINGS` clause may change
        auto definition_without_settings = [](const IAST & definition_ast)
        {
            auto cloned = definition_ast.clone();
            auto & decl = cloned->as<ASTProjectionDeclaration &>();
            cloned->reset(decl.with_settings);
            return cloned->formatWithSecretsOneLine();
        };

        const auto & old_projection = metadata.projections.get(projection_name);
        if (definition_without_settings(*old_projection.definition_ast) != definition_without_settings(*new_projection.definition_ast))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot modify projection {}: only the WITH SETTINGS clause may be changed, "
                "but the projection query differs from the existing one. "
                "Use DROP PROJECTION and ADD PROJECTION to change the query",
                projection_name);

        /// Intentionally not a mutation: the new settings apply lazily, to projection parts written
        /// by future inserts and merges. `MATERIALIZE PROJECTION` does not rebuild a projection that
        /// a part already has, so existing data picks up the new settings only when its parts are merged.
        metadata.projections.replace(std::move(new_projection));
    }
    else if (type == DROP_PROJECTION)
    {
        if (!partition && !clear)
            metadata.projections.remove(projection_name, if_exists);
    }
    else if (type == MODIFY_TTL)
    {
        metadata.table_ttl = TTLTableDescription::getTTLForTableFromAST(
            ttl,
            metadata.columns,
            context,
            metadata.primary_key,
            context->getSettingsRef()[Setting::allow_suspicious_ttl_expressions] ? TTLValidationMode::SkipValidation
                                                                                 : TTLValidationMode::Validate,
            /*trust_recompression_codec=*/ isSecondaryDDLReplay(context));
    }
    else if (type == REMOVE_TTL)
    {
        metadata.table_ttl = TTLTableDescription{};
    }
    else if (type == MODIFY_QUERY)
    {
        metadata.select = SelectQueryDescription::getSelectQueryFromASTForMatView(select, metadata.refresh != nullptr, context);

        SharedHeader as_select_sample = InterpreterSelectQueryAnalyzer::getSampleBlock(
            select->clone(), context, SelectQueryOptions().allowCompoundTableIdentifierQualification(false));

        /// A comment, unlike the other column attributes, stays valid for any type the new query gives the column.
        ColumnsDescription new_columns;
        for (const auto & column : as_select_sample->getNamesAndTypesList())
        {
            const auto * previous_column = metadata.columns.tryGet(column.name);
            new_columns.add(ColumnDescription(column.name, column.type, previous_column ? previous_column->comment : String{}));
        }
        metadata.columns = std::move(new_columns);
    }
    else if (type == MODIFY_REFRESH)
    {
        metadata.refresh = refresh->clone();
    }
    else if (type == MODIFY_SETTING)
    {
        auto settings_changes_ast = metadata.getSettingsChanges();
        if (!settings_changes_ast)
        {
            auto changes = make_intrusive<ASTSetQuery>();
            changes->is_standalone = false;
            settings_changes_ast = std::move(changes);
        }

        auto & settings_from_storage = settings_changes_ast->as<ASTSetQuery &>().changes;
        resetSettings(settings_from_storage, settings_resets, settings_defaults);

        for (const auto & change : settings_changes)
        {
            auto same_setting = [&change](const SettingChange & c) { return isSameSetting(c.name, change.name); };
            auto it = std::find_if(settings_from_storage.begin(), settings_from_storage.end(), same_setting);

            if (it == settings_from_storage.end())
            {
                settings_from_storage.push_back(change);
                continue;
            }

            /// The statement states the setting under a name of its own choosing, which need not be the one
            /// the definition was written with. It is still one setting, so it is left holding one entry:
            /// a definition can state a setting under each of its names, and the last of them is in effect.
            it->name = change.name;
            it->value = change.value;
            settings_from_storage.erase(
                std::remove_if(it + 1, settings_from_storage.end(), same_setting), settings_from_storage.end());
        }

        metadata.setSettingsChanges(settings_changes_ast);
        refreshSettingsDerivedMetadata(metadata, settings_defaults, context);
    }
    else if (type == RESET_SETTING)
    {
        if (!metadata.hasSettingsChanges())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot reset settings, because table does not have settings changes");

        auto settings_changes_ast = metadata.getSettingsChanges();
        resetSettings(settings_changes_ast->as<ASTSetQuery &>().changes, settings_resets, settings_defaults);
        metadata.setSettingsChanges(settings_changes_ast);
        refreshSettingsDerivedMetadata(metadata, settings_defaults, context);
    }
    else if (type == RENAME_COLUMN)
    {
        if (should_skip_column_operation(column_name))
            return;
        /// A query that runs again a DDL that its initiator has committed does not check it: the initiator has accepted the
        /// query, maybe with a version that did not have the check, and the replica has to store the same expressions as the
        /// initiator.
        const bool is_secondary_replay = isSecondaryDDLReplay(context);

        /// An `ALIAS` is evaluated on read, where `EPHEMERAL` columns are not visible: if a stored subcolumn has the name of the
        /// renamed `EPHEMERAL` column, the name in an `ALIAS` means this subcolumn, which the rename does not change. But an
        /// `ALIAS` used by an expression evaluated on insert means the `EPHEMERAL` column there, and a rename cannot keep both.
        bool skip_aliases = false;
        if (metadata.columns.has(column_name) && metadata.columns.get(column_name).default_desc.kind == ColumnDefaultKind::Ephemeral)
        {
            auto readable = metadata.columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, column_name);
            skip_aliases = readable && readable->isSubcolumn();
        }
        if (skip_aliases)
        {
            RenameColumnData check_data{column_name, rename_to};
            for (const auto & alias : getAliasesUsedOnInsert(metadata.columns))
            {
                auto expression = metadata.columns.get(alias).default_desc.expression->clone();
                const auto hash_before = expression->getTreeHash(/*ignore_aliases=*/ false);
                RenameColumnVisitor(check_data).visit(expression);
                if (expression->getTreeHash(/*ignore_aliases=*/ false) == hash_before)
                    continue;

                /// The initiator of a committed query that is run again has accepted the rename, so it is a version without
                /// this check, which renames the name in all `ALIAS` columns. The replica has to make the same expressions.
                if (is_secondary_replay)
                {
                    skip_aliases = false;
                    break;
                }

                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "Cannot rename column {} to {}: the ALIAS column {} uses this name and an expression evaluated on insert "
                    "uses the ALIAS column. On read the name means the subcolumn {}, on insert it means the EPHEMERAL column, "
                    "and the rename cannot keep both",
                    backQuote(column_name), backQuote(rename_to), backQuote(alias), backQuote(column_name));
            }
        }

        metadata.columns.rename(column_name, rename_to);
        RenameColumnData rename_data{column_name, rename_to};
        RenameColumnData key_rename_data{column_name, rename_to, /*rename_subcolumns=*/true, &metadata.columns};

        /// A rename that changes what a name inside a lambda refers to is refused, unless it is a secondary replay.
        auto rename_in = [&](ASTPtr & expression, RenameColumnData & data, bool is_ttl = false)
        {
            if (is_secondary_replay)
                RenameColumnVisitor(data).visit(expression);
            else
                renameColumnInStoredExpression(expression, data, is_ttl);
        };
        renameColumnInColumnDefaults(metadata.columns, rename_data, /*check=*/ !is_secondary_replay, skip_aliases);
        for (const auto & column : metadata.columns)
        {
            metadata.columns.modify(column.name, [&](ColumnDescription & column_to_modify)
            {
                if (column_to_modify.ttl)
                    rename_in(column_to_modify.ttl, rename_data, /*is_ttl=*/ true);
            });
        }
        if (metadata.table_ttl.definition_ast)
            rename_in(metadata.table_ttl.definition_ast, rename_data, /*is_ttl=*/ true);

        auto constraints_data = metadata.constraints.getConstraints();
        for (auto & constraint : constraints_data)
            rename_in(constraint, rename_data);
        metadata.constraints = ConstraintsDescription(constraints_data);

        if (metadata.isSortingKeyDefined())
            rename_in(metadata.sorting_key.definition_ast, key_rename_data);

        if (metadata.isPrimaryKeyDefined())
            rename_in(metadata.primary_key.definition_ast, key_rename_data);

        if (metadata.isSamplingKeyDefined())
            rename_in(metadata.sampling_key.definition_ast, key_rename_data);

        if (metadata.isPartitionKeyDefined())
            rename_in(metadata.partition_key.definition_ast, key_rename_data);

        if (metadata.secondary_indices.has(IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX + rename_to))
            metadata.dropImplicitIndicesForColumn(column_name);

        for (auto & index : metadata.secondary_indices)
        {
            /// For implicit indices, check the index name rather than column_names because
            /// for ALIAS columns, column_names contains the underlying expression columns.
            if (index.isImplicitlyCreated() && index.name == IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX + column_name)
            {
                index.definition_ast = createImplicitMinMaxIndexAST(rename_to);
                index.name = IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX + rename_to;
                /// For an ALIAS column the index covers the columns its expression expands to,
                /// which the column's own name never appears in, so a rename does not affect them.
                if (!metadata.columns.hasAlias(rename_to))
                    index.column_names = {rename_to};
            }
            else if (index.type == "vector_similarity")
            {
                /// vector_similarity positional arguments (method, distance function,
                /// dimensions, and the optional quantization / HNSW tuning) are constants
                /// that the parser accepts as bare identifiers but which
                /// getFieldFromIndexArgumentAST interprets as string literals. Visiting
                /// them would rewrite e.g. `hnsw` to the new column name when a column
                /// sharing that name is renamed. Only rename inside the indexed expression.
                const auto & declaration = index.definition_ast->as<const ASTIndexDeclaration &>();
                if (ASTPtr expression = declaration.getExpression())
                    rename_in(expression, rename_data);
            }
            else
            {
                const auto & declaration = index.definition_ast->as<const ASTIndexDeclaration &>();
                ASTPtr expression = declaration.getExpression();
                rename_in(expression, rename_data);

                /// Of the named arguments of a `text` index, only the values of `preprocessor` and `postprocessor` can reference columns.
                auto index_type = declaration.getType();
                if (index_type && index_type->arguments)
                {
                    for (auto argument : index_type->arguments->children)
                    {
                        const auto * function = argument->as<ASTFunction>();
                        if (function && function->name == "equals" && function->arguments && function->arguments->children.size() == 2)
                        {
                            if (const auto * key = function->arguments->children[0]->as<ASTIdentifier>())
                            {
                                if (key->name() != "preprocessor" && key->name() != "postprocessor")
                                    continue;
                                argument = function->arguments->children[1];
                            }
                        }
                        rename_in(argument, rename_data);
                    }
                }
            }
        }
    }
    else if (type == MODIFY_SQL_SECURITY)
        metadata.setSQLSecurity(sql_security->as<ASTSQLSecurity &>());
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong parameter type in ALTER query");
}

namespace
{

/// Checks if the only difference between two JSON (DataTypeObject) types is their
/// typed_paths. All other parameters must be identical, making this safe to treat
/// as a metadata-only conversion without rewriting data.
bool isJSONTypeHintOnlyChange(const IDataType * from_type, const IDataType * to_type)
{
    const auto * from_json = typeid_cast<const DataTypeObject *>(from_type);
    const auto * to_json = typeid_cast<const DataTypeObject *>(to_type);

    if (!from_json || !to_json)
        return false;

    if (from_json->getSchemaFormat() != DataTypeObject::SchemaFormat::JSON
        || to_json->getSchemaFormat() != DataTypeObject::SchemaFormat::JSON)
        return false;

    if (from_json->getMaxDynamicPaths() != to_json->getMaxDynamicPaths())
        return false;

    if (from_json->getMaxDynamicTypes() != to_json->getMaxDynamicTypes())
        return false;

    if (*from_json->getPathsToSkip() != *to_json->getPathsToSkip())
        return false;

    return true;
}

/// True metadata-only conversion: identical on-disk bytes, only the logical type changes
/// (e.g. `Date`<->`UInt16`, enum widening). Safe everywhere, including positionally-persisted
/// values. Recurses through `Array`/`Nullable`.
bool isTrueMetadataOnlyConversion(const IDataType * from, const IDataType * to)
{
    auto is_compatible_enum_types_conversion = [](const IDataType * from_type, const IDataType * to_type)
    {
        if (const auto * from_enum8 = typeid_cast<const DataTypeEnum8 *>(from_type))
        {
            if (const auto * to_enum8 = typeid_cast<const DataTypeEnum8 *>(to_type))
                return to_enum8->contains(*from_enum8);
        }

        if (const auto * from_enum16 = typeid_cast<const DataTypeEnum16 *>(from_type))
        {
            if (const auto * to_enum16 = typeid_cast<const DataTypeEnum16 *>(to_type))
                return to_enum16->contains(*from_enum16);
        }

        return false;
    };

    static const std::unordered_multimap<std::type_index, const std::type_info &> allowed_conversions =
        {
            { typeid(DataTypeEnum8),    typeid(DataTypeInt8)     },
            { typeid(DataTypeEnum16),   typeid(DataTypeInt16)    },
            { typeid(DataTypeDateTime), typeid(DataTypeUInt32)   },
            { typeid(DataTypeUInt32),   typeid(DataTypeDateTime) },
            { typeid(DataTypeDate),     typeid(DataTypeUInt16)   },
            { typeid(DataTypeUInt16),   typeid(DataTypeDate)     },
        };

    /// Unwrap some nested and check for valid conversions
    while (true)
    {
        /// types are equal, obviously pure metadata alter
        if (from->equals(*to))
            return true;

        /// We just adding something to enum, nothing changed on disk
        if (is_compatible_enum_types_conversion(from, to))
            return true;

        /// Types changed, but representation on disk didn't
        auto it_range = allowed_conversions.equal_range(typeid(*from));
        for (auto it = it_range.first; it != it_range.second; ++it)
        {
            if (it->second == typeid(*to))
                return true;
        }

        const auto * arr_from = typeid_cast<const DataTypeArray *>(from);
        const auto * arr_to = typeid_cast<const DataTypeArray *>(to);
        if (arr_from && arr_to)
        {
            from = arr_from->getNestedType().get();
            to = arr_to->getNestedType().get();
            continue;
        }

        const auto * nullable_from = typeid_cast<const DataTypeNullable *>(from);
        const auto * nullable_to = typeid_cast<const DataTypeNullable *>(to);
        if (nullable_from && nullable_to)
        {
            from = nullable_from->getNestedType().get();
            to = nullable_to->getNestedType().get();
            continue;
        }

        return false;
    }
}

bool isJSONLazyMetadataConversion(const IDataType * from, const IDataType * to, const ContextPtr & context)
{
    if (!context || !context->getSettingsRef()[Setting::enable_json_lazy_type_hints])
        return false;

    /// Identical types are byte-identical, not a lazy conversion.
    if (from->equals(*to))
        return false;

    /// Unwrap `Array`/`Nullable` to reach a JSON type at any depth.
    while (true)
    {
        if (isJSONTypeHintOnlyChange(from, to))
            return true;

        const auto * arr_from = typeid_cast<const DataTypeArray *>(from);
        const auto * arr_to = typeid_cast<const DataTypeArray *>(to);
        if (arr_from && arr_to)
        {
            from = arr_from->getNestedType().get();
            to = arr_to->getNestedType().get();
            continue;
        }

        const auto * nullable_from = typeid_cast<const DataTypeNullable *>(from);
        const auto * nullable_to = typeid_cast<const DataTypeNullable *>(to);
        if (nullable_from && nullable_to)
        {
            from = nullable_from->getNestedType().get();
            to = nullable_to->getNestedType().get();
            continue;
        }

        return false;
    }
}

/// True for named-Tuple subfield additions through `Array` and `Map` wrappers.
/// Existing fields must keep their names and order. `nested_lazy_settings` records other lazy
/// conversions required by retained fields and is merged only if the whole Tuple change is valid.
bool isNamedTupleSubfieldAddition(
    const IDataType * from,
    const IDataType * to,
    const ContextPtr & context,
    std::set<std::string_view> & nested_lazy_settings)
{
    if (!context || !context->getSettingsRef()[Setting::allow_metadata_only_named_tuple_alter])
        return false;

    if (from->equals(*to))
        return false;

    /// Unwrap Array
    if (const auto * arr_from = typeid_cast<const DataTypeArray *>(from))
    {
        const auto * arr_to = typeid_cast<const DataTypeArray *>(to);
        if (!arr_to)
            return false;
        return isNamedTupleSubfieldAddition(
            arr_from->getNestedType().get(), arr_to->getNestedType().get(), context, nested_lazy_settings);
    }

    if (typeid_cast<const DataTypeNullable *>(from))
        return false;

    /// Unwrap Map (check key equality)
    if (const auto * map_from = typeid_cast<const DataTypeMap *>(from))
    {
        const auto * map_to = typeid_cast<const DataTypeMap *>(to);
        if (!map_to)
            return false;
        if (!map_from->getKeyType()->equals(*map_to->getKeyType()))
            return false;
        return isNamedTupleSubfieldAddition(
            map_from->getValueType().get(), map_to->getValueType().get(), context, nested_lazy_settings);
    }

    /// Tuple level: check names present, ordering preserved, existing fields compatible
    const auto * tuple_from = typeid_cast<const DataTypeTuple *>(from);
    const auto * tuple_to = typeid_cast<const DataTypeTuple *>(to);
    if (!tuple_from || !tuple_to
        || !tuple_from->hasExplicitNames() || !tuple_to->hasExplicitNames())
        return false;

    const auto & from_names = tuple_from->getElementNames();
    const auto & from_types = tuple_from->getElements();
    const auto & to_names = tuple_to->getElementNames();
    const auto & to_types = tuple_to->getElements();

    bool found_addition = to_names.size() > from_names.size();
    std::optional<size_t> last_to_index;
    for (size_t i = 0; i < from_names.size(); ++i)
    {
        auto to_index = tuple_to->tryGetPositionByName(from_names[i]);
        if (!to_index || (last_to_index && *to_index <= *last_to_index))
            return false;
        last_to_index = to_index;
        const IDataType * old_elem = from_types[i].get();
        const IDataType * new_elem = to_types[*to_index].get();
        if (old_elem->equals(*new_elem))
            continue;

        if (isNamedTupleSubfieldAddition(old_elem, new_elem, context, nested_lazy_settings))
        {
            found_addition = true;
            continue;
        }
        if (isJSONLazyMetadataConversion(old_elem, new_elem, context))
        {
            nested_lazy_settings.emplace("enable_json_lazy_type_hints");
            continue;
        }
        if (!isTrueMetadataOnlyConversion(old_elem, new_elem))
            return false;
    }
    return found_addition;
}

/// Collects every setting that enables a lazy conversion for this type change. Lazy conversions
/// change the on-disk representation without scheduling an immediate mutation. Checks are
/// independent because one conversion may be enabled by more than one mechanism.
std::set<std::string_view> getLazyMetadataConversionSettings(
    const IDataType * from, const IDataType * to, const ContextPtr & context)
{
    std::set<std::string_view> settings;
    if (!context)
        return settings;

    std::set<std::string_view> named_tuple_nested_settings;
    if (isNamedTupleSubfieldAddition(from, to, context, named_tuple_nested_settings))
    {
        settings.emplace("allow_metadata_only_named_tuple_alter");
        settings.insert(named_tuple_nested_settings.begin(), named_tuple_nested_settings.end());
    }

    if (isJSONLazyMetadataConversion(from, to, context))
        settings.emplace("enable_json_lazy_type_hints");

    return settings;
}

}

bool AlterCommand::isSettingsAlter() const
{
    return type == MODIFY_SETTING || type == RESET_SETTING;
}

MutationStageDecision AlterCommand::getMutationStageDecision(
    const StorageInMemoryMetadata & metadata, const ContextPtr & context) const
{
    MutationStageDecision decision;
    if (ignore)
        return decision;

    if (isRemovingProperty() || type == REMOVE_TTL || type == REMOVE_SAMPLE_BY)
        return decision;

    if (type == DROP_INDEX || type == DROP_PROJECTION || type == RENAME_COLUMN || type == DROP_STATISTICS)
    {
        decision.requires_mutation = true;
        return decision;
    }

    if (type == DROP_COLUMN)
    {
        decision.requires_mutation = metadata.columns.hasColumnOrNested(GetColumnsOptions::AllPhysical, column_name)
            || isClearOfBlockColumns(metadata);
        return decision;
    }

    if (type != MODIFY_COLUMN || data_type == nullptr)
        return decision;

    for (const auto & column : metadata.columns.getAllPhysical())
    {
        if (column.name != column_name)
            continue;

        if (isTrueMetadataOnlyConversion(column.type.get(), data_type.get()))
            return decision;

        decision.lazy_settings = getLazyMetadataConversionSettings(column.type.get(), data_type.get(), context);
        decision.requires_mutation = decision.lazy_settings.empty();
        return decision;
    }
    return decision;
}

bool AlterCommand::isCommentAlter() const
{
    if (type == COMMENT_COLUMN || type == COMMENT_TABLE)
    {
        return true;
    }
    if (type == MODIFY_COLUMN)
    {
        /// Placement (FIRST/AFTER) and per-column SETTINGS change the replicated
        /// /columns (ColumnsDescription::operator== compares column order and
        /// settings, ignoring only the comment), so they are not comment-only.
        return comment.has_value() && codec == nullptr && data_type == nullptr && default_expression == nullptr && ttl == nullptr
            && settings_changes.empty() && settings_resets.empty() && column_statistics_decl == nullptr && after_column.empty() && !first;
    }
    return false;
}

bool AlterCommand::isTTLAlter(const StorageInMemoryMetadata & metadata) const
{
    if (type == MODIFY_TTL)
    {
        if (!metadata.table_ttl.definition_ast)
            return true;
        /// If TTL had not been changed, do not require mutations
        return metadata.table_ttl.definition_ast->formatIgnoringRedundantParentheses() != ttl->formatIgnoringRedundantParentheses();
    }

    if (!ttl || type != MODIFY_COLUMN)
        return false;

    bool column_ttl_changed = true;
    for (const auto & [name, ttl_ast] : metadata.columns.getColumnTTLs())
    {
        if (name == column_name && ttl->formatIgnoringRedundantParentheses() == ttl_ast->formatIgnoringRedundantParentheses())
        {
            column_ttl_changed = false;
            break;
        }
    }

    return column_ttl_changed;
}

bool AlterCommand::isRemovingProperty() const
{
    return to_remove != RemoveProperty::NO_PROPERTY;
}

bool AlterCommand::isClearOfBlockColumns(const StorageInMemoryMetadata & metadata) const
{
    return type == DROP_COLUMN && clear && DB::isClearOfBlockColumns(column_name, metadata);
}

bool AlterCommand::isDropOrRename() const
{
    return type == Type::DROP_COLUMN
        || type == Type::DROP_INDEX
        || type == Type::DROP_STATISTICS
        || type == Type::DROP_CONSTRAINT
        || type == Type::DROP_PROJECTION
        || type == Type::RENAME_COLUMN;
}

std::optional<MutationCommand> AlterCommand::tryConvertToMutationCommand(StorageInMemoryMetadata & metadata, ContextPtr context, bool share_nested_offsets) const
{
    if (!getMutationStageDecision(metadata, context).requires_mutation)
    {
        /// Even though this command doesn't require a mutation, we still need to apply it
        /// to the metadata so that subsequent commands see the updated state. For example,
        /// ADD COLUMN followed by RENAME COLUMN needs the new column to be visible.
        if (!ignore)
            apply(metadata, context, share_nested_offsets);
        return {};
    }

    MutationCommand result;

    if (type == MODIFY_COLUMN)
    {
        result.type = MutationCommand::Type::READ_COLUMN;
        result.column_name = column_name;
        result.data_type = data_type;
    }
    else if (type == DROP_COLUMN)
    {
        result.type = MutationCommand::Type::DROP_COLUMN;
        result.column_name = column_name;
        if (clear)
            result.clear = true;
    }
    else if (type == DROP_INDEX)
    {
        result.type = MutationCommand::Type::DROP_INDEX;
        result.column_name = index_name;
        if (clear)
            result.clear = true;
    }
    else if (type == DROP_STATISTICS)
    {
        result.type = MutationCommand::Type::DROP_STATISTICS;
        result.statistics_columns = statistics_columns;

        if (clear)
            result.clear = true;
    }
    else if (type == DROP_PROJECTION)
    {
        result.type = MutationCommand::Type::DROP_PROJECTION;
        result.column_name = projection_name;
        if (clear)
            result.clear = true;
    }
    else if (type == RENAME_COLUMN)
    {
        result.type = MutationCommand::Type::RENAME_COLUMN;
        result.column_name = column_name;
        result.rename_to = rename_to;
    }

    result.ast_text = ast->formatWithSecretsOneLine();
    result.has_partition = isCommandScopedToPartitions(ast->as<const ASTAlterCommand &>());
    const auto & settings = context->getSettingsRef();
    result.max_parser_depth = settings[Setting::max_parser_depth];
    result.max_parser_backtracks = settings[Setting::max_parser_backtracks];
    apply(metadata, context, share_nested_offsets);
    return result;
}

bool AlterCommands::hasTextIndex(const StorageInMemoryMetadata & metadata)
{
    for (const auto & index : metadata.secondary_indices)
    {
        if (index.type == TEXT_INDEX_NAME)
            return true;
    }
    return false;
}

bool AlterCommands::hasVectorSimilarityIndex(const StorageInMemoryMetadata & metadata)
{
    for (const auto & index : metadata.secondary_indices)
    {
        if (index.type == "vector_similarity")
            return true;
    }
    return false;
}

NameSet AlterCommands::getAddedIndexNames(const IndicesDescription & existing) const
{
    NameSet present;
    for (const auto & index : existing)
        present.insert(index.name);

    NameSet added;
    for (const AlterCommand & command : *this)
    {
        if (command.ignore)
            continue;

        if (command.type == AlterCommand::ADD_INDEX)
        {
            /// Otherwise `AlterCommand::apply` either skips it, with `IF NOT EXISTS`, or throws.
            if (present.insert(command.index_name).second)
                added.insert(command.index_name);
        }
        else if (command.type == AlterCommand::DROP_INDEX && !command.partition && !command.clear)
        {
            present.erase(command.index_name);
            added.erase(command.index_name);
        }
    }
    return added;
}

NameSet AlterCommands::getAddedProjectionNames(const ProjectionsDescription & existing) const
{
    NameSet present;
    for (const auto & projection : existing)
        present.insert(projection.name);

    NameSet added;
    for (const AlterCommand & command : *this)
    {
        if (command.ignore)
            continue;

        if (command.type == AlterCommand::ADD_PROJECTION)
        {
            /// Otherwise `AlterCommand::apply` either skips it, with `IF NOT EXISTS`, or throws.
            if (present.insert(command.projection_name).second)
                added.insert(command.projection_name);
        }
        else if (command.type == AlterCommand::DROP_PROJECTION && !command.partition && !command.clear)
        {
            present.erase(command.projection_name);
            added.erase(command.projection_name);
        }
    }
    return added;
}

namespace
{

/// The kind of the definition, and the name of its column, index, projection or constraint.
using StoredExpressionID = std::pair<std::string_view, String>;

constexpr std::string_view COLUMN_DEFAULT = "the default expression of column";
constexpr std::string_view COLUMN_TTL = "the TTL of column";
constexpr std::string_view TABLE_TTL = "the TTL of the table";
constexpr std::string_view SKIP_INDEX = "skip index";
constexpr std::string_view PROJECTION = "projection";
constexpr std::string_view CONSTRAINT = "constraint";

bool isTTL(const StoredExpressionID & id)
{
    return id.first == COLUMN_TTL || id.first == TABLE_TTL;
}

/// All the columns `n.*` of a `Nested`, in order: an expression can read one of them by its position.
struct ColumnsOfNested
{
    Names names;
    /// Some analyses leave out the columns of some kinds.
    std::vector<ColumnDefaultKind> kinds;

    bool operator==(const ColumnsOfNested &) const = default;
};

/// The columns that a name in a stored expression can mean. More than one if the analyses of the expression can differ.
struct ColumnsOfName
{
    /// The longer names first.
    Names columns;
    /// One of them has exactly this name, every analysis finds it, and the name does not mean another column if its first part is the table.
    bool is_exact = false;
    /// Of the `Nested` that the last part of the name names.
    ColumnsOfNested nested;
    /// The `ALIAS` and `EPHEMERAL` columns among them, only if the name can mean more than one thing. Then the kind decides which one is read:
    /// an index and a projection read an `ALIAS` column, but not an `EPHEMERAL` one.
    std::map<String, ColumnDefaultKind> not_stored;

    [[nodiscard]] bool isNested() const { return !nested.names.empty(); }
    [[nodiscard]] bool empty() const { return columns.empty() && !isNested(); }
    bool operator==(const ColumnsOfName &) const = default;
};

/// In the order of the traversal: a `RENAME` changes the names, but not their number and order.
using NamesInExpression = std::vector<const ASTIdentifier *>;

/// A `TTL` executes its subqueries on their own, so a name in one is a column of the tables that the subquery reads.
void collectIdentifiers(const IAST & ast, const NameSet & lambda_parameters, bool is_ttl, NamesInExpression & names)
{
    checkStackSize();

    if (is_ttl && ast.as<ASTSubquery>())
        return;

    /// `* EXCEPT (name)` never reads `name`, also when it is not a column.
    if (ast.as<ASTColumnsExceptTransformer>())
        return;

    /// The table name in `FROM` is not a column.
    if (const auto * table = ast.as<ASTTableExpression>())
    {
        for (const auto & child : {table->subquery, table->table_function})
            if (child)
                collectIdentifiers(*child, lambda_parameters, is_ttl, names);
        return;
    }

    /// Not `as`: the operand of `IN` can be an `ASTTableIdentifier` and still name a column.
    if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(&ast))
    {
        if (!lambda_parameters.contains(identifier->name_parts.front()))
            names.push_back(identifier);
        return;
    }

    const auto * function = ast.as<ASTFunction>();
    if (function && isASTLambdaFunction(*function))
    {
        NameSet inner_parameters = lambda_parameters;
        for (auto & name : RequiredSourceColumnsMatcher::extractNamesFromLambda(*function))
            inner_parameters.insert(std::move(name));
        collectIdentifiers(*function->arguments->children[1], inner_parameters, is_ttl, names);
        return;
    }

    const auto * table_argument = is_ttl && function ? getTableArgumentOfFunctionInTTL(*function) : nullptr;
    if (dynamic_cast<const ASTIdentifier *>(table_argument))
    {
        for (const auto & argument : function->arguments->children)
            if (argument.get() != table_argument)
                collectIdentifiers(*argument, lambda_parameters, is_ttl, names);
        return;
    }

    for (const auto & child : ast.children)
        collectIdentifiers(*child, lambda_parameters, is_ttl, names);
}

NamesInExpression getNamesInExpression(const StoredExpressionID & id, const IAST & expression)
{
    NamesInExpression names;
    collectIdentifiers(expression, {}, isTTL(id), names);
    return names;
}

using NestedByName = std::unordered_map<String, ColumnsOfNested>;

NestedByName getNestedByName(const ColumnsDescription & columns)
{
    NestedByName nested_by_name;
    for (const auto & column : columns)
    {
        if (!isArray(column.type))
            continue;
        for (const auto & [nested_name, _] : Nested::getAllColumnAndSubcolumnPairs(column.name))
        {
            auto & nested = nested_by_name[String(nested_name)];
            nested.names.push_back(column.name);
            nested.kinds.push_back(column.default_desc.kind);
        }
    }
    return nested_by_name;
}

/// Whether the first `size` parts are a name that the analysis of a default, a projection or an index gives to the table.
bool isTableNameInAnalysis(const Strings & name_parts, size_t size)
{
    static const std::set<Strings> table_names = {
        {"dummy"}, {"dummy", "dummy"}, {"one"}, {"system", "one"},
        {"_analyze_expression_table"}, {"_analyze_expression_db", "_analyze_expression_table"}};
    return table_names.contains(Strings(name_parts.begin(), name_parts.begin() + size));
}

/// `visible_columns`: the kinds of columns that every analysis of the expression finds by a name without dots.
ColumnsOfName getColumnsOfName(
    const Strings & name_parts, GetColumnsOptions::Kind visible_columns, const ColumnsDescription & columns, const NestedByName & nested_by_name)
{
    ColumnsOfName result;
    bool is_found = false;
    for (size_t qualifier = 0; qualifier < name_parts.size(); ++qualifier)
    {
        /// The longer name wins, but not in an analysis that does not see that column, or with `analyzer_compatibility_prefer_alias_over_subcolumn`.
        if (!result.columns.empty() && !isTableNameInAnalysis(name_parts, qualifier))
            continue;

        is_found = false;
        const String name = fmt::format("{}", fmt::join(name_parts.begin() + qualifier, name_parts.end(), "."));

        if (const auto * column = columns.tryGet(name))
        {
            result.columns.push_back(name);
            result.is_exact = qualifier == 0;
            if (columns.tryGetColumn(name_parts.size() == 1 ? visible_columns : GetColumnsOptions::AllPhysical, name))
            {
                is_found = true;
                continue;
            }
            result.not_stored.emplace(name, column->default_desc.kind);
        }

        for (const auto & [column_name, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(name))
        {
            const auto * column = columns.tryGet(String(column_name));
            if (column && column->type->tryGetSubcolumnType(subcolumn_name))
            {
                result.columns.emplace_back(column_name);
                result.is_exact &= qualifier == 0;
                if (columns.hasPhysical(column->name))
                    is_found = true;
                else
                    result.not_stored.emplace(column->name, column->default_desc.kind);
            }
        }
    }
    if (const auto nested = nested_by_name.find(name_parts.back()); nested != nested_by_name.end() && !is_found)
        result.nested = nested->second;
    if (result.columns.size() == 1 && !result.isNested())
        result.not_stored.clear();
    /// An analysis that does not find the column with exactly this name reads the other one. So does a default, if the `INSERT` does not
    /// have that column.
    else if (result.is_exact && (name_parts.size() > 1 || result.columns.size() > 1))
        result.is_exact = visible_columns != GetColumnsOptions::All && columns.tryGetColumn(visible_columns, result.columns.front()).has_value();
    return result;
}

/// An `ALIAS` is computed on read. There the name of an `EPHEMERAL` column means the field or the `Nested` of the same name, if there is one.
void removeEphemeralColumns(ColumnsOfName & name)
{
    const auto is_ephemeral = [&](const String & column)
    {
        const auto it = name.not_stored.find(column);
        return it != name.not_stored.end() && it->second == ColumnDefaultKind::Ephemeral;
    };
    if (!name.isNested() && std::ranges::all_of(name.columns, is_ephemeral))
        return;

    name.is_exact = name.is_exact && !is_ephemeral(name.columns.front());
    std::erase_if(name.columns, is_ephemeral);
    std::erase_if(name.not_stored, [](const auto & column) { return column.second == ColumnDefaultKind::Ephemeral; });
    if (name.columns.size() == 1 && !name.isNested())
        name.not_stored.clear();
}

/// Only the part that reads columns: the arguments of the type of an index can be identifiers too, but they are not columns.
ASTPtr getExpressionOfDefinition(const IAST & definition)
{
    if (const auto * index = definition.as<ASTIndexDeclaration>())
        return index->getExpression();

    const auto & projection = definition.as<const ASTProjectionDeclaration &>();
    if (projection.query)
        return projection.query->ptr();

    /// `TYPE commit_order` only stores the columns of the list, the other type sorts by them.
    auto query = make_intrusive<ASTProjectionSelectQuery>();
    query->setExpression(
        projection.type->name == ProjectionIndexCommitOrder::name ? ASTProjectionSelectQuery::Expression::SELECT
                                                                  : ASTProjectionSelectQuery::Expression::ORDER_BY,
        projection.index->ptr());
    return query;
}

/// `nullptr` if the sorting key is a list of several expressions.
const IAST * getSortingKeyOfProjection(const ASTProjectionSelectQuery & query)
{
    const auto order_by = query.orderBy();
    if (!order_by || !order_by->as<ASTExpressionList>())
        return order_by.get();
    return order_by->children.size() == 1 ? order_by->children.front().get() : nullptr;
}

template <typename Predicate>
bool hasNode(const IAST & ast, const Predicate & predicate)
{
    checkStackSize();
    return predicate(ast) || std::ranges::any_of(ast.children, [&](const auto & child) { return hasNode(*child, predicate); });
}

struct MatcherInExpression
{
    const IAST * ast;
    /// An element of the `SELECT` of a projection: each of the columns is computed on its own.
    bool is_select_element = false;
};

using MatchersInExpression = std::vector<MatcherInExpression>;

void collectMatchers(const IAST & ast, MatchersInExpression & matchers)
{
    checkStackSize();

    /// Its matchers select columns of the tables that it reads.
    if (ast.as<ASTSubquery>())
        return;

    if (isColumnMatcher(ast))
        matchers.push_back({.ast = &ast});

    const auto * projection = ast.as<ASTProjectionSelectQuery>();
    for (const auto & child : ast.children)
    {
        if (!projection || child != projection->select())
        {
            collectMatchers(*child, matchers);
            continue;
        }

        for (const auto & element : child->children)
        {
            if (!isColumnMatcher(*element))
            {
                collectMatchers(*element, matchers);
                continue;
            }

            /// Without `APPLY` it only copies the columns, nothing is computed from their values.
            if (hasNode(*element, [](const IAST & node) { return node.as<ASTColumnsApplyTransformer>() != nullptr; }))
                matchers.push_back({.ast = element.get(), .is_select_element = true});
            for (const auto & child_of_matcher : element->children)
                collectMatchers(*child_of_matcher, matchers);
        }
    }
}

MatchersInExpression getMatchersInExpression(const IAST & expression)
{
    MatchersInExpression matchers;
    collectMatchers(expression, matchers);
    return matchers;
}

Names getColumnsOfMatcher(
    const StoredExpressionID & id, const IAST & matcher, GetColumnsOptions::Kind visible_columns, const ColumnsDescription & columns, const ContextPtr & context)
{
    const auto node = buildQueryTree(matcher.clone(), context);
    auto & matcher_node = node->as<MatcherNode &>();

    /// `a.*` can also select the fields of a `Tuple`.
    const auto & qualifier = matcher_node.getQualifiedIdentifier().getParts();
    if (matcher_node.isQualified() && !isTableNameInAnalysis(qualifier, qualifier.size()))
        return {};

    Names result;
    /// `COLUMNS(b, a)` reads them in this order, and not in the order of the table.
    if (matcher_node.getMatcherType() == MatcherNodeType::COLUMNS_LIST)
    {
        for (const auto & identifier : matcher_node.getColumnsIdentifiers())
            if (const auto & name = identifier.getFullName(); columns.tryGetColumn(visible_columns, name) && !matcher_node.isColumnDiscardedByTransformers(name))
                result.push_back(name);
        return result;
    }

    for (const auto & column : columns.get(id.first == PROJECTION && matcher_node.isAsteriskMatcher() ? GetColumnsOptions::Ordinary : visible_columns))
        if (matcher_node.isMatchingColumn(column.name) && !matcher_node.isColumnDiscardedByTransformers(column.name))
            result.push_back(column.name);
    return result;
}

template <typename Callback>
void forEachStoredExpression(const StorageInMemoryMetadata & metadata, Callback && callback)
{
    for (const auto & column : metadata.columns)
    {
        if (const auto & expression = column.default_desc.expression)
            callback(
                StoredExpressionID{COLUMN_DEFAULT, column.name},
                *expression,
                column.default_desc.kind == ColumnDefaultKind::Alias ? GetColumnsOptions::AllPhysicalAndAliases : GetColumnsOptions::All);
        if (column.ttl)
            callback(StoredExpressionID{COLUMN_TTL, column.name}, *column.ttl, GetColumnsOptions::AllPhysical);
    }

    if (metadata.table_ttl.definition_ast)
        callback(StoredExpressionID{TABLE_TTL, ""}, *metadata.table_ttl.definition_ast, GetColumnsOptions::AllPhysical);

    for (const auto & constraint : metadata.constraints.getConstraints())
    {
        const auto & declaration = constraint->as<const ASTConstraintDeclaration &>();
        callback(StoredExpressionID{CONSTRAINT, declaration.name}, *declaration.expr, GetColumnsOptions::AllPhysical);
    }

    /// An implicit index is not a stored text, it is generated again for the columns that the table has.
    for (const auto & index : metadata.secondary_indices)
        if (!index.isImplicitlyCreated())
            callback(
                StoredExpressionID{SKIP_INDEX, index.name},
                *getExpressionOfDefinition(*index.definition_ast),
                GetColumnsOptions::AllPhysicalAndAliases);

    auto visit_projection = [&](const IAST & definition)
    {
        const auto & name = definition.as<const ASTProjectionDeclaration &>().name;
        callback(StoredExpressionID{PROJECTION, name}, *getExpressionOfDefinition(definition), GetColumnsOptions::AllPhysicalAndAliases);
    };
    for (const auto & projection : metadata.projections)
        visit_projection(*projection.definition_ast);
    for (const auto & definition : metadata.projections.getUnavailableDefinitions())
        visit_projection(*definition);
}

bool startsWithAlias(const IAST & expression, const ASTIdentifier & name)
{
    return hasNode(expression, [&](const IAST & node) { return node.tryGetAlias() == name.name_parts.front(); });
}

/// The analysis of a TTL leaves out only the branch of a literal condition, and nothing can read that branch later.
/// But it executes a scalar subquery, and the result can be another one later.
bool isTTLWithoutSubquery(const StoredExpressionID & id, const IAST & expression)
{
    return isTTL(id) && !hasNode(expression, [](const IAST & node) { return node.as<ASTSubquery>() != nullptr; });
}

bool mayMeanNothing(const StoredExpressionID & id, const IAST & expression, const ASTIdentifier & name)
{
    return startsWithAlias(expression, name) || isTTLWithoutSubquery(id, expression);
}

/// A name of an alias reads the column instead with `prefer_column_name_to_alias`, or where it stands inside that alias.
bool mayGetColumn(const StoredExpressionID & id, const IAST & expression, const ASTIdentifier & name, bool is_new)
{
    return (is_new || isTTLWithoutSubquery(id, expression)) && !startsWithAlias(expression, name);
}

/// `a.b` is a field of the alias `a`, or a column of the table if `a` has no such field. In a projection the table has the name `one`,
/// so `one.*` selects the fields of a column, an alias or a lambda parameter `one`, or the columns of the table if `one` has no fields.
const ASTIdentifier * findNameThatDependsOnTypes(
    const IAST & expression, const NamesInExpression & names, const std::vector<ColumnsOfName> & columns_of_names, const MatchersInExpression & matchers)
{
    for (size_t i = 0; i < names.size(); ++i)
        if (names[i]->name_parts.size() > 1 && !columns_of_names[i].empty() && startsWithAlias(expression, *names[i]))
            return names[i];

    for (const auto & matcher : matchers)
    {
        for (const auto & child : matcher.ast->children)
        {
            const auto * qualifier = child->as<ASTIdentifier>();
            if (!qualifier || !isTableNameInAnalysis(qualifier->name_parts, qualifier->name_parts.size()))
                continue;

            /// A lambda parameter is not among the names.
            const auto name = std::ranges::find(names, qualifier);
            if (name == names.end() || !columns_of_names[name - names.begin()].empty() || startsWithAlias(expression, *qualifier))
                return qualifier;
        }
    }
    return nullptr;
}

String getKindAndType(const ColumnDescription & column)
{
    return fmt::format("{} {}", toString(column.default_desc.kind), column.type->getName());
}

/// For each name: the kinds and types of the columns that it can mean. An alias in the expression keeps its type if they are the same,
/// and also those of the columns that the matchers select.
using TypesOfNames = std::vector<Strings>;

TypesOfNames getTypesOfNames(const NamesInExpression & names, const std::vector<ColumnsOfName> & columns_of_names, const ColumnsDescription & columns)
{
    TypesOfNames result(names.size());
    for (size_t i = 0; i < names.size(); ++i)
    {
        for (const auto & column : columns_of_names[i].columns)
            result[i].push_back(getKindAndType(columns.get(column)));

        const size_t prefix_size = names[i]->name_parts.back().size() + 1;
        for (const auto & column : columns_of_names[i].nested.names)
            result[i].push_back(fmt::format("{} {}", column.substr(prefix_size), getKindAndType(columns.get(column))));
    }
    return result;
}

/// A stored expression keeps its text, so after a change of columns it can read a field of another column (`a.b` of the `Tuple` `a`) or
/// a whole `Nested`. The access check of the query does not see it, because such an `ALTER` contains no expression.
class ColumnsOfStoredExpressions
{
public:
    ColumnsOfStoredExpressions(const StorageInMemoryMetadata & metadata, ContextPtr context_)
        : context(std::move(context_))
    {
        const auto nested_by_name = getNestedByName(metadata.columns);
        forEachStoredExpression(metadata, [&](const StoredExpressionID & id, const IAST & expression, GetColumnsOptions::Kind visible_columns)
        {
            columns_by_expression.emplace(id, getStoredNames(id, expression, visible_columns, metadata.columns, nested_by_name, /* is_new = */ false));
        });
    }

    /// Must be called after each applied command, with the metadata that the command has produced.
    void follow(const AlterCommand & command, const StorageInMemoryMetadata & metadata)
    {
        auto previous = std::exchange(columns_by_expression, {});

        if (command.type == AlterCommand::RENAME_COLUMN)
            for (const auto & kind : {COLUMN_DEFAULT, COLUMN_TTL})
                if (auto entry = previous.extract({kind, command.column_name}))
                    previous.emplace(StoredExpressionID{kind, command.rename_to}, std::move(entry.mapped()));

        for (auto & [_, stored] : previous)
        {
            for (auto & name : stored.columns)
                followColumns(name.nested.names, command, metadata.columns);
            for (auto & matcher : stored.matchers)
            {
                followColumns(matcher.selected, command, metadata.columns);
                followColumns(matcher.not_selected, command, metadata.columns);
            }
        }

        /// Old metadata can have several constraints with one name. A command changes the first of them.
        if (command.type == AlterCommand::DROP_CONSTRAINT)
            std::ignore = previous.extract({CONSTRAINT, command.constraint_name});

        auto written_expressions = getExpressionsWrittenBy(command);
        const auto nested_by_name = getNestedByName(metadata.columns);
        forEachStoredExpression(metadata, [&](const StoredExpressionID & id, const IAST & expression, GetColumnsOptions::Kind visible_columns)
        {
            const bool is_written = written_expressions.erase(id) > 0;
            if (auto entry = previous.extract(id); entry && !is_written)
                columns_by_expression.insert(std::move(entry));
            else
                columns_by_expression.emplace(
                    id, getStoredNames(id, expression, visible_columns, metadata.columns, nested_by_name, /* is_new = */ true));
        });
    }

    void check(const StorageInMemoryMetadata & metadata)
    {
        const auto nested_by_name = getNestedByName(metadata.columns);
        const auto aliases_used_on_insert = getAliasesUsedOnInsert(metadata.columns);
        forEachStoredExpression(metadata, [&](const StoredExpressionID & id, const IAST & expression, GetColumnsOptions::Kind visible_columns)
        {
            const bool is_computed_only_on_read
                = id.first == COLUMN_DEFAULT && metadata.columns.hasAlias(id.second) && !aliases_used_on_insert.contains(id.second);
            const auto entry = columns_by_expression.extract(id);
            const auto names = getNamesInExpression(id, expression);
            const auto matchers = getMatchersInExpression(expression);
            const auto current = getStoredNames(id, expression, visible_columns, metadata.columns, nested_by_name, /* is_new = */ false);
            if (!entry || names.size() != entry.mapped().columns.size() || matchers.size() != entry.mapped().matchers.size())
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR, "Cannot compare the names in {} {} before and after the ALTER", id.first, backQuote(id.second));

            for (size_t i = 0; i < names.size(); ++i)
            {
                auto before = entry.mapped().columns[i];
                auto after = current.columns[i];
                if (is_computed_only_on_read)
                {
                    removeEphemeralColumns(before);
                    removeEphemeralColumns(after);
                }

                /// A `RENAME` changes the name in the text too.
                const bool is_column_itself = before.is_exact && after.is_exact && after.columns.size() == 1 && !after.isNested();
                const bool is_new_name = before.empty() && !after.isNested() && mayGetColumn(id, expression, *names[i], entry.mapped().is_new);
                if (before == after || is_column_itself || is_new_name)
                    continue;

                /// A constant condition can hide the name from the analysis. Then it would read the next column that gets this name.
                if (after.empty() && mayMeanNothing(id, expression, *names[i]))
                    continue;

                String consequence;
                if (after.empty())
                    consequence = "not be a column";
                else if (before.isNested() && after.isNested())
                    consequence = fmt::format("read other columns of the Nested {}, or in another order", backQuote(names[i]->shortName()));
                else if (after.isNested())
                    consequence = fmt::format("read the whole Nested {}", backQuote(names[i]->shortName()));
                else
                    consequence = fmt::format(
                        "read column{} {}",
                        after.columns.size() == 1 ? "" : "s",
                        fmt::join(after.columns | std::views::transform([](const auto & column) { return backQuote(column); }), ", "));

                refuse(after.empty() ? ErrorCodes::UNKNOWN_IDENTIFIER : ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, id, backQuote(names[i]->name()), consequence);
            }

            if (entry.mapped().types != current.types)
                if (const auto * name = findNameThatDependsOnTypes(expression, names, current.columns, matchers))
                    refuse(
                        ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, id, backQuote(name->name()),
                        "depend on another type, and can mean a column instead of a field");

            for (size_t i = 0; i < matchers.size(); ++i)
            {
                const auto & before = entry.mapped().matchers[i];
                const auto & after = current.matchers[i];

                /// An element of `SELECT` can get a new column, but not one that the table has already.
                const bool is_changed = matchers[i].is_select_element
                    ? std::ranges::any_of(after.selected, [&](const auto & column) { return std::ranges::contains(before.not_selected, column); })
                    : before.selected != after.selected;
                if (is_changed)
                    refuse(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, id, matchers[i].ast->formatForErrorMessage(), "read other columns, or in another order");
            }
        });
    }

private:
    struct ColumnsOfMatcher
    {
        Names selected;
        /// The other columns of the table, only for an element of `SELECT`.
        Names not_selected;
    };

    struct StoredNames
    {
        std::vector<ColumnsOfName> columns;
        std::vector<ColumnsOfMatcher> matchers;
        /// Of the names, then of each column that a matcher selects. Empty if no name depends on them.
        TypesOfNames types;
        /// The text is a part of this `ALTER`. A later command of it can add the column that the text names.
        bool is_new = false;
    };

    static void followColumns(Names & names, const AlterCommand & command, const ColumnsDescription & columns)
    {
        for (auto & name : names)
        {
            if (command.type == AlterCommand::RENAME_COLUMN && name == command.column_name)
                name = command.rename_to;
            /// A column that is added with this name later is another one.
            if (!columns.has(name))
                name.clear();
        }
    }

    [[noreturn]] static void refuse(int code, const StoredExpressionID & id, const String & name, const String & consequence)
    {
        throw Exception(
            code,
            "Cannot apply ALTER because {}{} names {}, which would then {}. "
            "If this is intended, drop it and add it again (or modify the expression) in the same ALTER, after the other changes",
            id.first, id.second.empty() ? "" : " " + backQuote(id.second), name, consequence);
    }

    [[nodiscard]] StoredNames getStoredNames(
        const StoredExpressionID & id,
        const IAST & expression,
        GetColumnsOptions::Kind visible_columns,
        const ColumnsDescription & columns,
        const NestedByName & nested_by_name,
        bool is_new) const
    {
        StoredNames result;
        result.is_new = is_new;
        const auto names = getNamesInExpression(id, expression);
        const auto matchers = getMatchersInExpression(expression);
        for (const auto * name : names)
            result.columns.push_back(getColumnsOfName(name->name_parts, visible_columns, columns, nested_by_name));
        const bool depends_on_types = findNameThatDependsOnTypes(expression, names, result.columns, matchers) != nullptr;
        if (depends_on_types)
            result.types = getTypesOfNames(names, result.columns, columns);
        const auto * projection = expression.as<ASTProjectionSelectQuery>();
        const auto * sorting_key = projection ? getSortingKeyOfProjection(*projection) : nullptr;
        for (const auto & matcher : matchers)
        {
            auto & [selected, not_selected] = result.matchers.emplace_back();
            selected = getColumnsOfMatcher(id, *matcher.ast, visible_columns, columns, context);
            /// `ORDER BY *` sorts only by the last of the columns, and the others are not read.
            if (matcher.ast == sorting_key && selected.size() > 1)
                selected.erase(selected.begin(), selected.end() - 1);
            if (depends_on_types)
                for (const auto & column : selected)
                    result.types.push_back({getKindAndType(columns.get(column))});
            if (matcher.is_select_element)
                for (const auto & column : columns)
                    if (!std::ranges::contains(selected, column.name))
                        not_selected.push_back(column.name);
        }
        return result;
    }

    /// Not `MODIFY PROJECTION`: it cannot change the query.
    static std::set<StoredExpressionID> getExpressionsWrittenBy(const AlterCommand & command)
    {
        std::set<StoredExpressionID> result;
        if (command.type == AlterCommand::MODIFY_COLUMN && command.default_expression)
            result.emplace(COLUMN_DEFAULT, command.column_name);
        if (command.type == AlterCommand::MODIFY_COLUMN && command.ttl)
            result.emplace(COLUMN_TTL, command.column_name);
        if (command.type == AlterCommand::MODIFY_TTL)
            result.emplace(TABLE_TTL, "");
        if (command.type == AlterCommand::MODIFY_CONSTRAINT)
            result.emplace(CONSTRAINT, command.constraint_name);
        return result;
    }

    ContextPtr context;
    std::multimap<StoredExpressionID, StoredNames> columns_by_expression;
};

}

void AlterCommands::apply(
    StorageInMemoryMetadata & metadata,
    ContextPtr context,
    bool share_nested_offsets,
    const MergeTreeSettings * settings_defaults) const
{
    if (!prepared)
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Alter commands is not prepared. Cannot apply. It's a bug");

    auto metadata_copy = metadata;
    ColumnsOfStoredExpressions columns_of_stored_expressions(metadata, context);

    for (const AlterCommand & command : *this)
    {
        if (!command.ignore)
        {
            command.apply(metadata_copy, context, share_nested_offsets, &metadata.columns, settings_defaults);
            columns_of_stored_expressions.follow(command, metadata_copy);
        }
    }

    const bool columns_changed = metadata_copy.columns != metadata.columns;

    /// Keys must be what CREATE and a reload resolve in the global context (parts persist their types),
    /// so a session setting must not decide them here either.
    ContextPtr key_context = context->getGlobalContext();
    if (context->isAnalyzingBackgroundExpressions())
    {
        auto background_key_context = Context::createCopy(key_context);
        background_key_context->setAnalyzingBackgroundExpressions(true);
        key_context = background_key_context;
    }

    /// Changes in columns may lead to changes in keys expression.
    metadata_copy.sorting_key.recalculateWithNewAST(metadata_copy.sorting_key.definition_ast, metadata_copy.columns, metadata_copy.virtuals, key_context);
    if (metadata_copy.primary_key.definition_ast != nullptr)
    {
        metadata_copy.primary_key = KeyDescription::getPrimaryKeyFromAST(
            metadata_copy.primary_key.definition_ast, metadata_copy.sorting_key, metadata_copy.columns, metadata_copy.virtuals, key_context);
    }
    else
    {
        metadata_copy.primary_key = KeyDescription::getKeyFromAST(metadata_copy.sorting_key.definition_ast, metadata_copy.columns, metadata_copy.virtuals, key_context);
        metadata_copy.primary_key.definition_ast = nullptr;
    }

    /// And in partition key expression
    if (metadata_copy.partition_key.definition_ast != nullptr)
        metadata_copy.partition_key.recalculateWithNewAST(metadata_copy.partition_key.definition_ast, metadata_copy.columns, metadata_copy.virtuals, key_context);

    /// Derived inputs and types can change even when the partition key output structure does not.
    if (metadata_copy.minmax_count_projection && columns_changed)
    {
        auto minmax_columns = metadata_copy.getColumnsRequiredForPartitionKey();
        auto partition_key = metadata_copy.partition_key.expression_list_ast->clone();
        FunctionNameNormalizer::visit(partition_key.get());
        metadata_copy.minmax_count_projection.emplace(ProjectionDescription::getMinMaxCountProjection(
            metadata_copy.columns, partition_key, minmax_columns, metadata_copy.primary_key, metadata_copy.sorting_key, &metadata_copy.partition_key, key_context));
    }

    // /// And in sample key expression
    if (metadata_copy.sampling_key.definition_ast != nullptr)
        metadata_copy.sampling_key.recalculateWithNewAST(metadata_copy.sampling_key.definition_ast, metadata_copy.columns, metadata_copy.virtuals, key_context);

    /// Changes in columns may lead to changes in secondary indices
    const ColumnsDescription columns_with_virtuals = metadata_copy.getColumnsWithVirtuals();
    /// The resolved index type is persisted, so it must be the type a fresh reload resolves: analyse it
    /// in the global context, not in the session that happens to issue the `ALTER`.
    const ContextPtr index_context = context->getGlobalContext();
    const bool is_secondary_ddl_replay = isSecondaryDDLReplay(context);
    for (auto & index : metadata_copy.secondary_indices)
    {
        try
        {
            /// Existing indices are rebuilt because the column layout changed, not because the user
            /// redefined them, so an unrelated `ALTER` must not start failing on grandfathered metadata.
            /// But if this `ALTER` changed an `ALIAS` column the index expands through, the expanded
            /// expression is fresh user input and must pass the same checks as a new definition. Compare
            /// before compiling: the compilation builds the sets of `IN`, so an unvalidated `x IN table`
            /// in a changed alias would already read that table. A secondary replay of a committed `Replicated`
            /// database entry was already validated by its initiator (possibly an older server), so it is exempt.
            auto expanded_expression_list = IndexDescription::getExpandedExpressionList(index.definition_ast, columns_with_virtuals, index_context);
            const bool validate_expressions = !is_secondary_ddl_replay
                && (!index.expression_list_ast || !expanded_expression_list
                    || expanded_expression_list->getTreeHash(/* ignore_aliases = */ false)
                        != index.expression_list_ast->getTreeHash(/* ignore_aliases = */ false));

            index = IndexDescription::getIndexFromAST(
                index.definition_ast, columns_with_virtuals, index.isImplicitlyCreated(), index.escape_filenames, index_context,
                validate_expressions);
        }
        catch (const Exception & exception)
        {
            throw Exception(exception.code(), "Cannot apply ALTER because it breaks skip index {}: {}", index.name, exception.message());
        }
    }

    /// Only the declared ones, and only now: the rebuild above resolves them against the schema every
    /// command produced, which is what gets stored. Existing indices stay unauthorised on purpose.
    const NameSet declared_indices = getAddedIndexNames(metadata.secondary_indices);

    for (const auto & index : metadata_copy.secondary_indices)
    {
        if (declared_indices.contains(index.name))
            checkTextIndexPreAndPostProcessorPermissions(index, context);
    }

    /// Changes in columns may lead to changes in projections
    ProjectionsDescription new_projections;
    for (const auto & projection : metadata_copy.projections)
    {
        try
        {
            /// Check if we can still build projection from new metadata.
            auto new_projection = ProjectionDescription::getProjectionFromAST(projection.definition_ast, metadata_copy.columns, &metadata_copy.partition_key, context);
            /// Check if new metadata has the same keys as the old one.
            if (!blocksHaveEqualStructure(projection.sample_block_for_keys, new_projection.sample_block_for_keys))
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN, "Cannot ALTER column");
            /// Check if new metadata is convertible from old metadata for projection.
            Block old_projection_block = projection.sample_block;
            performRequiredConversions(old_projection_block, new_projection.sample_block.getNamesAndTypesList(), context, metadata_copy.getColumns());
            new_projections.add(std::move(new_projection));
        }
        catch (const Exception & exception)
        {
            throw Exception(exception.code(), "Cannot apply ALTER because it breaks projection {}: {}", projection.name, exception.message());
        }
    }
    for (const auto & definition_ast : metadata_copy.projections.getUnavailableDefinitions())
        new_projections.addUnavailable(definition_ast->clone());
    metadata_copy.projections = std::move(new_projections);

    /// Changes in columns may lead to changes in TTL expressions.
    auto column_ttl_asts = metadata_copy.columns.getColumnTTLs();
    /// Columns that get a TTL from this `ALTER`. The TTL of any other column is a stored definition, even if a rename in
    /// this `ALTER` changes its name or the names it reads.
    NameSet columns_with_fresh_ttl;
    for (const AlterCommand & command : *this)
        if (!command.ignore && command.ttl && (command.type == AlterCommand::ADD_COLUMN || command.type == AlterCommand::MODIFY_COLUMN))
            columns_with_fresh_ttl.insert(command.column_name);
    metadata_copy.column_ttls_by_name.clear();
    for (const auto & [name, ast] : column_ttl_asts)
    {
        try
        {
            /// A column TTL that this `ALTER` does not define is a stored definition: it was checked against the settings of
            /// the query that defined it, so the aggregates in it are not checked against the settings of this query
            /// (`IAggregateFunction::checkAllowedBySettings`). A column TTL has no `RECOMPRESS`, so nothing else is trusted.
            const bool is_stored_definition = !columns_with_fresh_ttl.contains(name);
            auto new_ttl_entry = TTLDescription::getTTLFromAST(
                ast,
                metadata_copy.columns,
                context,
                metadata_copy.primary_key,
                context->getSettingsRef()[Setting::allow_suspicious_ttl_expressions] ? TTLValidationMode::SkipValidation
                                                                                     : TTLValidationMode::Validate,
                /*trust_recompression_codec=*/ is_stored_definition);
            metadata_copy.column_ttls_by_name[name] = new_ttl_entry;
        }
        catch (const Exception & exception)
        {
            throw Exception(
                exception.code(), "Cannot apply ALTER because it breaks the TTL of column {}: {}", backQuote(name), exception.message());
        }
    }

    /// Changes in columns may make their codecs invalid.
    if (columns_changed)
    {
        try
        {
            validateColumnCodecs(metadata_copy.columns, CodecValidationSettings::trusted());

            /// The codecs of a column that this `ALTER` adds or gives a type are checked with its final type, as `CREATE` checks
            /// them: an earlier command may have set them for another type. The codecs of any other column are stored definitions.
            if (!is_secondary_ddl_replay && !context->getSettingsRef()[Setting::allow_suspicious_codecs])
            {
                NameSet columns_typed_by_alter;
                for (const AlterCommand & command : *this)
                    if (!command.ignore
                        && (command.type == AlterCommand::ADD_COLUMN || (command.type == AlterCommand::MODIFY_COLUMN && command.data_type)))
                        columns_typed_by_alter.insert(command.column_name);

                const auto & factory = CompressionCodecFactory::instance();
                for (const auto & column : metadata_copy.columns)
                {
                    if (!columns_typed_by_alter.contains(column.name))
                        continue;
                    try
                    {
                        if (column.codec)
                            factory.checkCodecIsApplicableToDataTypesKnownAtInsert(column.codec, *column.type);
                        for (const auto & [subcolumn_name, subcolumn_codec] : column.subcolumn_codecs)
                            if (auto subcolumn_type = column.type->tryGetSubcolumnType(subcolumn_name))
                                factory.checkCodecIsApplicableToDataTypesKnownAtInsert(subcolumn_codec, *subcolumn_type);
                    }
                    catch (Exception & exception)
                    {
                        exception.addMessage("while validating the codecs of column {}", backQuote(column.name));
                        throw;
                    }
                }
            }
        }
        catch (const Exception & exception)
        {
            throw Exception(exception.code(), "Cannot apply ALTER because the codecs of a column would become invalid: {}", exception.message());
        }
    }

    if (metadata_copy.table_ttl.definition_ast != nullptr)
    {
        try
        {
            /// A codec of `RECOMPRESS` that this `ALTER` defines was checked against the settings of the query when its
            /// `MODIFY TTL` command was applied; one that was already stored is trusted, as an unchanged column `CODEC` is.
            metadata_copy.table_ttl = TTLTableDescription::getTTLForTableFromAST(
                metadata_copy.table_ttl.definition_ast,
                metadata_copy.columns,
                context,
                metadata_copy.primary_key,
                context->getSettingsRef()[Setting::allow_suspicious_ttl_expressions] ? TTLValidationMode::SkipValidation
                                                                                     : TTLValidationMode::Validate,
                /*trust_recompression_codec=*/ true);
        }
        catch (const Exception & exception)
        {
            throw Exception(exception.code(), "Cannot apply ALTER because it breaks the TTL of the table: {}", exception.message());
        }
    }

    /// Also if the columns are the same as before: they can have been different when a command wrote its expression.
    if (!is_secondary_ddl_replay)
        columns_of_stored_expressions.check(metadata_copy);

    metadata = std::move(metadata_copy);
}


void AlterCommands::prepare(const StorageInMemoryMetadata & metadata, bool share_nested_offsets)
{
    auto columns = metadata.columns;
    std::unordered_set<String> columns_with_full_type_modify;

    /// Used to tell whether a command restates the definition the table already has, so it must not
    /// depend on whether the redundant parentheses were written on one side and not on the other.
    auto ast_to_str = [](const ASTPtr & query) -> String
    {
        if (!query)
            return "";
        return query->formatIgnoringRedundantParentheses();
    };

    for (size_t i = 0; i < size(); ++i)
    {
        auto & command = (*this)[i];
        bool has_column = columns.has(command.column_name) || (share_nested_offsets && columns.hasNested(command.column_name));
        if (command.type == AlterCommand::MODIFY_COLUMN)
        {
            if (!has_column)
            {
                if (auto subcolumn = columns.tryGetSubcolumn(command.column_name))
                {
                    command.column_name = subcolumn->getNameInStorage();
                    command.subcolumn_name = subcolumn->getSubcolumnName();
                    has_column = true;
                }
            }

            if (!has_column && command.if_exists)
                command.ignore = true;

            if (!command.ignore)
            {
                if (command.add_enum_values)
                {
                    if (columns_with_full_type_modify.contains(command.column_name))
                    {
                        throw Exception(
                            ErrorCodes::NOT_IMPLEMENTED,
                            "Cannot combine `MODIFY COLUMN` with an explicit type and `MODIFY COLUMN ... ADD ENUM VALUES` "
                            "in a single ALTER query");
                    }

                    /// `ADD ENUM VALUES` derives the resulting type by merging against the existing column, so
                    /// the column must be present in the working snapshot. If it is not (e.g. the column is added
                    /// by a preceding `ADD COLUMN` in the same statement, which does not advance the snapshot),
                    /// fail explicitly instead of silently dropping the modification.
                    if (!has_column)
                        throw Exception(
                            ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                            "Cannot ADD ENUM VALUES to column {}: it does not exist in the table. Adding enum values to a "
                            "column created in the same ALTER statement is not supported.",
                            backQuote(command.column_name));

                }
                else if (command.data_type)
                    columns_with_full_type_modify.emplace(command.column_name);
            }

            if (has_column)
            {
                const auto & column_from_table = columns.get(command.column_name);
                struct EnumTypeInfo
                {
                    const IDataTypeEnum * enum_type = nullptr;
                    bool is_nullable = false;
                    bool is_enum16 = false;
                };

                auto get_enum_type = [](const IDataType * dt) -> EnumTypeInfo
                {
                    const auto * column_enum_type = dynamic_cast<const IDataTypeEnum *>(dt);
                    if (column_enum_type)
                    {
                        bool is_enum16 = typeid_cast<const DataTypeEnum16 *>(column_enum_type);
                        return {column_enum_type, false, is_enum16};
                    }

                    const auto * column_nullable_type = dynamic_cast<const DataTypeNullable *>(dt);
                    if (column_nullable_type)
                    {
                        const auto * column_nullable_enum_type = dynamic_cast<const IDataTypeEnum *>(column_nullable_type->getNestedType().get());
                        if (column_nullable_enum_type)
                        {
                            bool is_enum16 = typeid_cast<const DataTypeEnum16 *>(column_nullable_enum_type);
                            return {column_nullable_enum_type, true, is_enum16};
                        }
                    }
                    return {};
                };

                if (command.add_enum_values)
                {
                    EnumTypeInfo eti = get_enum_type(column_from_table.type.get());
                    if (!eti.enum_type)
                        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot ADD ENUM VALUES to column {}", command.column_name);

                    DataTypePtr enum_dt = tryCreateAddToEnumType(command.add_enum_values, eti.is_enum16);
                    if (enum_dt)
                    {
                        const auto * column_enum_type = eti.enum_type;
                        if (const auto * alter_enum_type = dynamic_cast<const IDataTypeEnum *>(enum_dt.get());
                            alter_enum_type && alter_enum_type->isAdd())
                        {
                            if (const auto * base_enum8 = typeid_cast<const DataTypeEnum8 *>(column_enum_type))
                            {
                                if (const auto * add_enum8 = typeid_cast<const DataTypeEnum8 *>(alter_enum_type))
                                    command.data_type = mergeEnumTypes<Int8>(*base_enum8, *add_enum8);
                                else
                                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong Enum type");
                            }
                            else if (const auto * base_enum16 = typeid_cast<const DataTypeEnum16 *>(column_enum_type))
                            {
                                if (const auto * add_enum16 = typeid_cast<const DataTypeEnum16 *>(alter_enum_type))
                                    command.data_type = mergeEnumTypes<Int16>(*base_enum16, *add_enum16);
                                else
                                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong Enum type");
                            }
                            else
                            {
                                throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong Enum type");
                            }


                            if (eti.is_nullable)
                            {
                                command.data_type = make_intrusive<DataTypeNullable>(command.data_type);
                            }

                            /// Advance the working snapshot so that a subsequent command in the same
                            /// ALTER statement (e.g. another `ADD ENUM VALUES` on the same column) merges
                            /// against the already-extended type instead of the original one. Without this,
                            /// `MODIFY COLUMN x ADD ENUM VALUES('a'), MODIFY COLUMN x ADD ENUM VALUES('b')`
                            /// would lose `a`, because the commands are applied sequentially afterwards.
                            columns.modify(command.column_name, [&](ColumnDescription & col) { col.type = command.data_type; });
                        }
                    }
                }
            }
        }
        else if (command.type == AlterCommand::ADD_COLUMN)
        {
            if (has_column && command.if_not_exists)
                command.ignore = true;
        }
        else if (command.type == AlterCommand::DROP_COLUMN
                || command.type == AlterCommand::COMMENT_COLUMN
                || command.type == AlterCommand::RENAME_COLUMN)
        {
            if (!has_column && command.if_exists && !command.isClearOfBlockColumns(metadata))
                command.ignore = true;
        }
        else if (command.type == AlterCommand::MODIFY_ORDER_BY)
        {
            if (ast_to_str(command.order_by) == ast_to_str(metadata.sorting_key.definition_ast))
                command.ignore = true;
        }
    }

    prepared = true;
}


/// The advice appended to a "cannot remove <kind>" error, chosen per kind because `REMOVE` does not
/// accept every one of them. Deliberately a `switch` with no `default`, so that a new
/// `ColumnDefaultKind` is a compile error here rather than a sentence naming a syntax that does not
/// exist: that is how `defaultKindToGetKind` in `ColumnsDescription.cpp` was kept correct when
/// `Ephemeral` was added, while this message was not.
static String removePropertyHint(ColumnDefaultKind kind, const String & column_name)
{
    switch (kind)
    {
        case ColumnDefaultKind::Default:
        case ColumnDefaultKind::Materialized:
        case ColumnDefaultKind::Alias:
            /// `ParserAlterQuery` accepts exactly these three of the four kinds after `REMOVE`.
            return "Use REMOVE " + toString(kind) + " to delete it";
        case ColumnDefaultKind::Ephemeral:
            /// There is no `REMOVE EPHEMERAL`, and nothing for it to strip: an `EPHEMERAL` column is
            /// neither stored nor readable, it exists only as an input to other columns' default
            /// expressions at `INSERT` time. Name the two operations that do exist instead.
            return "EPHEMERAL is not removable as a property: use DROP COLUMN " + backQuote(column_name)
                + " to delete the column, or MODIFY COLUMN to replace it with a DEFAULT, MATERIALIZED or ALIAS expression";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid ColumnDefaultKind");
}

namespace
{

/// `MODIFY COLUMN <subcolumn> CODEC(...)` and `MODIFY COLUMN <subcolumn> REMOVE CODEC` are the only commands for a subcolumn.
void validateSubcolumnCodecCommand(
    const AlterCommand & command, const NameAndTypePair & subcolumn, const ColumnsDescription & columns, const StoragePtr & table, const ContextPtr & context)
{
    const bool only_codec = !command.data_type && !command.default_expression && !command.comment && !command.ttl
        && command.settings_changes.empty() && command.settings_resets.empty() && !command.column_statistics_decl
        && !command.add_enum_values && command.after_column.empty() && !command.first
        && (command.to_remove == AlterCommand::RemoveProperty::NO_PROPERTY || command.to_remove == AlterCommand::RemoveProperty::CODEC)
        && (command.codec || command.to_remove == AlterCommand::RemoveProperty::CODEC);
    if (!only_codec)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Only CODEC can be modified or removed for subcolumn {} of column {}",
            backQuote(subcolumn.getSubcolumnName()), backQuote(subcolumn.getNameInStorage()));

    if (!table->supportsSubcolumnCodecs())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Engine {} doesn't support codecs for subcolumns", table->getName());

    if (command.to_remove == AlterCommand::RemoveProperty::CODEC)
    {
        if (!columns.get(subcolumn.getNameInStorage()).subcolumn_codecs.contains(subcolumn.getSubcolumnName()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Subcolumn {} doesn't have CODEC, cannot remove it", backQuote(command.column_name));
        return;
    }

    if (!context->getSettingsRef()[Setting::enable_subcolumn_codecs])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Subcolumn codecs are experimental. Set enable_subcolumn_codecs = 1 to use them");

    CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(
        command.codec, subcolumn.type,
        isSecondaryDDLReplay(context) ? CodecValidationSettings::trusted() : CodecValidationSettings(context->getSettingsRef()));
}

void checkQuantizedCodecIsSupported(const AlterCommand & command, const StoragePtr & table, const ContextPtr & context)
{
    if (tryExtractQuantizedCodecParams(command.codec) && !table->supportsQuantizedCodec() && !isSecondaryDDLReplay(context))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Engine {} doesn't support the Quantized codec of column {}",
            table->getName(), backQuote(command.column_name));
}

}

void AlterCommands::validate(const StoragePtr & table, ContextPtr context) const
{
    /// `ON LOCAL GROUP` commands change only the runtime overrides, the storage checks them in `prepareLocalGroupSettings`.
    if (anyOnLocalGroup())
    {
        if (!table->supportsLocalGroupSettings())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "`ON LOCAL GROUP` is only supported for `SharedMergeTree` tables and refreshable materialized views in `Shared` databases");
        return;
    }

    /// Load the table before taking its metadata: a table that is not loaded yet has no virtual columns.
    const auto table_merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load);
    const bool is_secondary_replay = isSecondaryDDLReplay(context);
    const bool reject_reserved_names = (table_merge_tree || table->isMergeTree())
        && !context->getSettingsRef()[Setting::allow_reserved_column_names] && !is_secondary_replay;
    /// Only on the initiator, like the constraint check: a replay applies what the initiator committed.
    const bool reject_always_failing_defaults
        = !context->getSettingsRef()[Setting::allow_default_expressions_that_always_fail] && !is_secondary_replay;

    const auto metadata = table->getInMemoryMetadataPtr(context, false);
    const auto virtuals = metadata->virtuals;

    bool share_nested = true;
    if (table_merge_tree)
        share_nested = (*table_merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets];

    auto all_columns = metadata->columns;
    struct DefaultToCheck
    {
        String column_name;
        ASTPtr expression;
        DataTypePtr type;
        ColumnDefaultKind kind;
        /// The expression comes from this `ALTER`, so it is checked with the settings of the query, not the stored ones.
        bool from_query;
    };
    VectorWithMemoryTracking<DefaultToCheck> defaults_to_check;
    const auto erase_default_to_check = [&](const String & column_name)
    {
        std::erase_if(
            defaults_to_check, [&](const DefaultToCheck & default_to_check) { return default_to_check.column_name == column_name; });
    };

    /// Columns whose default is evaluated at insert time (DEFAULT, MATERIALIZED); their expressions
    /// must not reference virtual columns. An external-target (`TO`) materialized view forwards inserts
    /// to its target using the target metadata and never evaluates its own column defaults, so a default
    /// over a virtual column is inert there and is left out of this set.
    NameSet insert_time_default_columns;
    /// New `DEFAULT` and `MATERIALIZED` expressions of a `MergeTree` table, also computed in the background for existing parts.
    ASTPtr background_default_expr_list = make_intrusive<ASTExpressionList>();
    bool defaults_evaluated_at_insert_time = true;
    if (const auto * mv = dynamic_cast<const StorageMaterializedView *>(table.get()))
        defaults_evaluated_at_insert_time = mv->hasInnerTable();
    NameSet modified_columns;
    NameSet cleared_columns;
    NameSet renamed_columns;
    NameSet new_default_columns;
    NameSet columns_with_new_ttl;
    /// A secondary replay re-executes what its initiator already validated.
    const CodecValidationSettings codec_validation_settings = isSecondaryDDLReplay(context)
        ? CodecValidationSettings::trusted() : CodecValidationSettings(context->getSettingsRef());
    auto check_codec_is_applied = [&](const AlterCommand & command)
    {
        if (isSecondaryDDLReplay(context))
            return;
        /// An `Alias` forwards the ALTER to the last table of its chain.
        StoragePtr storage = table;
        if (const auto * alias = table->as<StorageAlias>())
        {
            const auto [target_database, target_table] = alias->getTargetChain().back();
            storage = DatabaseCatalog::instance().tryGetTable(StorageID(target_database, target_table), context);
        }
        if (storage && StorageFactory::instance().refusesColumnCodecs(storage->getName()))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Engine {} doesn't apply column codecs, so column {} cannot have {}",
                storage->getName(), backQuote(command.column_name), command.codec->formatForErrorMessage());
    };
    /// Not on the replay of a committed `Replicated` database entry, which an older version may have accepted.
    DataTypeValidationSettings type_name_depth_settings;
    type_name_depth_settings.validate_type_name_depth = !isSecondaryDDLReplay(context);
    for (size_t i = 0; i < size(); ++i)
    {
        const auto & command = (*this)[i];

        if (command.ttl && !table->supportsTTL())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Engine {} doesn't support TTL clause", table->getName());

        /// A constraint expression is evaluated per block and read by block row, so an `arrayJoin` inside
        /// it would check a row against another row's value, or read past the end of a shorter column.
        /// `MODIFY CONSTRAINT` replaces the stored declaration in place, so it installs a new expression
        /// just like `ADD CONSTRAINT` does. Screened wherever the expression is stated, whether or not
        /// `apply()` goes on to install it, so that the answer does not depend on the name being taken.
        if ((command.type == AlterCommand::ADD_CONSTRAINT || command.type == AlterCommand::MODIFY_CONSTRAINT)
            && command.constraint_decl)
            ConstraintsDescription({command.constraint_decl}).checkExpressionsPreserveRowCount();

        /// `column_statistics_decl` covers the column-declaration spelling
        /// `ALTER TABLE t ADD/MODIFY COLUMN c UInt64 STATISTICS(...)`, which must honor the same
        /// gate as the dedicated `ADD/DROP/MODIFY STATISTICS` commands.
        if ((command.type == AlterCommand::ADD_STATISTICS || command.type == AlterCommand::DROP_STATISTICS
             || command.type == AlterCommand::MODIFY_STATISTICS || command.column_statistics_decl != nullptr)
            && !context->getSettingsRef()[Setting::allow_statistics])
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Alter table with statistics is disabled. Turn on allow_statistics");

        /// Storages that reject the dedicated `ADD/DROP/MODIFY STATISTICS` commands in `checkAlterIsPossible`
        /// must not accept statistics through the column-declaration spelling either, so that engine support
        /// doesn't depend on how the same logical alter is spelled.
        if (command.column_statistics_decl != nullptr && !table->supportsStatistics())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Engine {} doesn't support statistics", table->getName());

        /// Reject a `CHECK` constraint that can never be evaluated before it gets into the metadata.
        /// The companion row-count check (`checkExpressionsPreserveRowCount`) runs earlier in this loop.
        /// Only on the initiating execution: a secondary replay of a committed `Replicated` database entry
        /// (e.g. one accepted by an older server during a rolling upgrade) must not fail on it, like the
        /// fresh-definition check of `CREATE TABLE`.
        if ((command.type == AlterCommand::ADD_CONSTRAINT || command.type == AlterCommand::MODIFY_CONSTRAINT) && !is_secondary_replay)
            ConstraintsDescription::validateNoSubqueries({command.constraint_decl}, context);

        const auto & column_name = command.column_name;
        if (command.type == AlterCommand::ADD_COLUMN)
        {
            if (all_columns.has(column_name) || (share_nested && all_columns.hasNested(column_name)))
            {
                if (!command.if_not_exists)
                    throw Exception(ErrorCodes::DUPLICATE_COLUMN,
                                    "Cannot add column {}: column with this name already exists",
                                    backQuote(column_name));
                continue;
            }

            if (!command.data_type)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Data type have to be specified for column {} to add", backQuote(column_name));

            validateDataType(command.data_type, DataTypeValidationSettings(context->getSettingsRef()));
            validateAggregateFunctionTypes(command.data_type, context->getSettingsRef());
            checkAllTypesAreAllowedInTable(NamesAndTypesList{{command.column_name, command.data_type}});

            if (virtuals.tryGet(column_name, VirtualsKind::Persistent, VirtualsMaterializationPlace::All))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot add column {}: this column name is reserved for persistent virtual column", backQuote(column_name));

            if (command.default_kind == ColumnDefaultKind::Ephemeral
                && virtuals.tryGet(column_name, VirtualsKind::Ephemeral, VirtualsMaterializationPlace::All))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot add ephemeral column {}: it conflicts with a virtual column of the same name",
                    backQuote(column_name));

            if (reject_reserved_names && virtuals.has(column_name))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot add column {}: this column name is reserved for a virtual column. "
                    "Use another name or enable the setting `allow_reserved_column_names`",
                    backQuote(column_name));

            if (command.codec)
            {
                check_codec_is_applied(command);
                CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(
                    command.codec,
                    command.data_type,
                    codec_validation_settings);
                checkQuantizedCodecIsSupported(command, table, context);
            }

            ColumnDescription column(column_name, command.data_type);

            if (command.default_expression)
            {
                column.default_desc.expression = command.default_expression->clone();
                column.default_desc.ephemeral_default = command.ephemeral_default;
                column.default_desc.kind = command.default_kind;
            }

            /// Advance the working snapshot with the exact columns, defaults included, that `apply` would materialize
            /// (flatten_nested expansion), not a synthetic top-level `n`, so a later command in the
            /// same ALTER that targets a real flattened child (e.g. RENAME COLUMN `n.b`) sees it.
            for (auto & col : columnsAddedByAlter(all_columns, column, context, command.if_not_exists, share_nested))
            {
                if (col.default_desc.expression)
                    new_default_columns.insert(col.name);
                validateDataType(col.type, type_name_depth_settings);
                all_columns.add(std::move(col));
            }
        }
        else if (command.type == AlterCommand::MODIFY_COLUMN)
        {
            if (!all_columns.has(column_name))
            {
                if (auto subcolumn = all_columns.tryGetSubcolumn(column_name))
                {
                    if (renamed_columns.contains(subcolumn->getNameInStorage()))
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot rename and modify the same column {} "
                                                                     "in a single ALTER query", backQuote(subcolumn->getNameInStorage()));
                    validateSubcolumnCodecCommand(command, *subcolumn, all_columns, table, context);
                    modified_columns.emplace(subcolumn->getNameInStorage());
                    continue;
                }

                if (!command.if_exists)
                {
                    throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK, "Wrong column. Cannot find column {} to modify{}",
                                    backQuote(column_name), all_columns.getHintsMessage(column_name));
                }
                continue;
            }

            if (renamed_columns.contains(column_name))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot rename and modify the same column {} "
                                                             "in a single ALTER query", backQuote(column_name));

            if (command.default_kind == ColumnDefaultKind::Ephemeral
                && virtuals.tryGet(column_name, VirtualsKind::Ephemeral, VirtualsMaterializationPlace::All))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot modify column {} to ephemeral: it conflicts with a virtual column of the same name",
                    backQuote(column_name));

            if (command.codec)
            {
                /// `default_kind` holds its enumerator's zero value unless `default_expression` is set.
                const bool becomes_physical = command.default_expression
                    && (command.default_kind == ColumnDefaultKind::Default || command.default_kind == ColumnDefaultKind::Materialized);
                if (all_columns.hasAlias(column_name) && !becomes_physical)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot specify codec for column type ALIAS");
                check_codec_is_applied(command);
                /// The type is optional here, and a codec can resolve differently per type, so
                /// validate against the type the column will have, as `apply` does.
                CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(
                    command.codec,
                    command.data_type ? command.data_type : all_columns.get(column_name).type,
                    codec_validation_settings);
                checkQuantizedCodecIsSupported(command, table, context);
            }
            auto column_default = all_columns.getDefault(column_name);
            if (column_default)
            {
                if (command.to_remove == AlterCommand::RemoveProperty::DEFAULT && column_default->kind != ColumnDefaultKind::Default)
                {
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Cannot remove DEFAULT from column {}, because column default type is {}. {}",
                        backQuote(column_name), toString(column_default->kind),
                        removePropertyHint(column_default->kind, column_name));
                }
                if (command.to_remove == AlterCommand::RemoveProperty::MATERIALIZED && column_default->kind != ColumnDefaultKind::Materialized)
                {
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Cannot remove MATERIALIZED from column {}, because column default type is {}. {}",
                        backQuote(column_name), toString(column_default->kind),
                        removePropertyHint(column_default->kind, column_name));
                }
                if (command.to_remove == AlterCommand::RemoveProperty::ALIAS && column_default->kind != ColumnDefaultKind::Alias)
                {
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Cannot remove ALIAS from column {}, because column default type is {}. {}",
                        backQuote(column_name), toString(column_default->kind),
                        removePropertyHint(column_default->kind, column_name));
                }
            }

            /// FIXME: Modifying the column to/from Object(JSON) is broken.
            /// Looks like there is something around default expression for this column (method `getDefault` is not implemented for the data type Object).
            /// But after ALTER TABLE MODIFY COLUMN we need to fill existing rows with something (exactly the default value) or calculate the common type for it.
            /// So we don't allow to do it for now.
            if (command.data_type)
            {
                validateDataType(command.data_type, DataTypeValidationSettings(context->getSettingsRef()));
                validateDataType(command.data_type, type_name_depth_settings);
                validateAggregateFunctionTypes(command.data_type, context->getSettingsRef());
                checkAllTypesAreAllowedInTable(NamesAndTypesList{{command.column_name, command.data_type}});

                /// Later commands of the same ALTER, such as a codec for a subcolumn of the new type, see the new type.
                all_columns.modify(column_name, [&](ColumnDescription & column) { column.type = command.data_type; });
            }

            if (command.isRemovingProperty())
            {
                if (!column_default && command.to_remove == AlterCommand::RemoveProperty::DEFAULT)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Column {} doesn't have DEFAULT, cannot remove it",
                        backQuote(column_name));

                if (!column_default && command.to_remove == AlterCommand::RemoveProperty::ALIAS)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Column {} doesn't have ALIAS, cannot remove it",
                        backQuote(column_name));

                if (!column_default && command.to_remove == AlterCommand::RemoveProperty::MATERIALIZED)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Column {} doesn't have MATERIALIZED, cannot remove it",
                        backQuote(column_name));

                const auto & column_from_table = all_columns.get(column_name);
                if (command.to_remove == AlterCommand::RemoveProperty::TTL && column_from_table.ttl == nullptr)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Column {} doesn't have TTL, cannot remove it",
                        backQuote(column_name));
                if (command.to_remove == AlterCommand::RemoveProperty::CODEC && column_from_table.codec == nullptr)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Column {} doesn't have CODEC, cannot remove it",
                        backQuote(column_name));
                if (command.to_remove == AlterCommand::RemoveProperty::COMMENT && column_from_table.comment.empty())
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Column {} doesn't have COMMENT, cannot remove it",
                        backQuote(column_name));
            }

            /// Keep `all_columns` as `apply` leaves it, so that a later type change in this `ALTER` checks the current default.
            if (command.to_remove == AlterCommand::RemoveProperty::DEFAULT
                || command.to_remove == AlterCommand::RemoveProperty::MATERIALIZED
                || command.to_remove == AlterCommand::RemoveProperty::ALIAS)
            {
                all_columns.modify(column_name, [](ColumnDescription & column) { column.default_desc = ColumnDefault{}; });
                erase_default_to_check(column_name);
            }
            else if (command.default_expression)
            {
                all_columns.modify(
                    column_name,
                    [&command](ColumnDescription & column)
                    {
                        column.default_desc.kind = command.default_kind;
                        column.default_desc.expression = command.default_expression->clone();
                        column.default_desc.ephemeral_default = command.ephemeral_default;
                    });
                new_default_columns.insert(column_name);
            }

            modified_columns.emplace(column_name);
        }
        else if (command.type == AlterCommand::DROP_COLUMN)
        {
            if (command.isClearOfBlockColumns(*metadata))
            {
                /// Nothing to check: the columns stay in the table, the mutation only removes them from the parts.
            }
            else if (all_columns.has(command.column_name) || (share_nested && all_columns.hasNested(command.column_name)))
            {
                if (!command.clear) /// CLEAR column is Ok even if there are dependencies.
                {
                    /// Check if we are going to DROP a column that some other columns depend on.
                    {
                        auto execution_context = Context::createCopy(context);
                        /// Column defaults are stored SQL: read table names in them as written.
                        execution_context->setAllowCompoundTableIdentifierQualification(false);
                        if (execution_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
                            execution_context->setSetting("enable_case_insensitive_syntax", false);
                        /// They were checked against the settings of the query that defined them, the aggregates in them are not
                        /// checked against the settings of this query (`IAggregateFunction::checkAllowedBySettings`).
                        markContextForStoredDefinition(execution_context);
                        /// The analyzer expands an `ALIAS`: one set by this `ALTER` can read a column that a later command adds.
                        ColumnsDescription checked_columns = all_columns;
                        for (const auto & checked_column : all_columns)
                            if (new_default_columns.contains(checked_column.name) && checked_column.default_desc.kind == ColumnDefaultKind::Alias)
                                checked_columns.modify(checked_column.name, [](ColumnDescription & description) { description.default_desc = {}; });
                        /// An expression evaluated on insert (`DEFAULT`, `MATERIALIZED`) can read `EPHEMERAL` columns. An `ALIAS` is
                        /// evaluated on read, where a name of an `EPHEMERAL` column means the stored subcolumn of the same name. If
                        /// there is no such subcolumn, the name can only mean the `EPHEMERAL` column, which the `ALIAS` depends on.
                        auto insert_storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, checked_columns.withEphemeralColumnsAsOrdinary());
                        auto insert_table_expression = std::make_shared<TableNode>(insert_storage, execution_context);
                        ColumnsDescription read_columns = checked_columns;
                        for (const auto & ephemeral : checked_columns.getEphemeral())
                        {
                            auto readable = checked_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, ephemeral.name);
                            if (!readable || !readable->isSubcolumn())
                                read_columns.modify(ephemeral.name, [](ColumnDescription & description) { description.default_desc = {}; });
                        }
                        auto read_storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, read_columns);
                        auto read_table_expression = std::make_shared<TableNode>(read_storage, execution_context);
                        auto get_selected_columns = [&](const ASTPtr & ast, const std::shared_ptr<TableNode> & table_expression_node)
                        {
                            auto expression = buildQueryTree(ast->clone(), execution_context);
                            QueryAnalyzer analyzer(true);
                            analyzer.resolve(expression, table_expression_node, execution_context);
                            GlobalPlannerContextPtr global_planner_context = std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
                            auto planner_context = std::make_shared<PlannerContext>(execution_context, global_planner_context, SelectQueryOptions{});
                            collectSetsAndSourceColumns(expression, planner_context);
                            Names result;
                            if (const auto * table_expression = planner_context->getTableExpressionDataOrNull(table_expression_node))
                                result = table_expression->getSelectedColumnsNames();
                            return result;
                        };
                        for (const ColumnDescription & column : all_columns)
                        {
                            /// The final check resolves new defaults against the columns that this `ALTER` leaves.
                            if (new_default_columns.contains(column.name))
                                continue;

                            const auto & default_expression = column.default_desc.expression;
                            if (!default_expression)
                                continue;

                            const bool is_alias = column.default_desc.kind == ColumnDefaultKind::Alias;
                            const auto & table_expression_node = is_alias ? read_table_expression : insert_table_expression;
                            /// An `ALIAS` used by an expression evaluated on insert is expanded there, with the `EPHEMERAL` columns
                            /// visible: follow such `ALIAS` columns and analyze them in the same way.
                            VectorWithMemoryTracking<ASTPtr> to_analyze{default_expression};
                            NameSet followed_aliases;
                            while (!to_analyze.empty())
                            {
                                auto ast = to_analyze.back();
                                to_analyze.pop_back();
                                for (const auto & selected_column : get_selected_columns(ast, table_expression_node))
                                {
                                    /// For an `ALIAS`, a stored subcolumn takes precedence over an `EPHEMERAL` column of the same name.
                                    std::optional<NameAndTypePair> column_name_and_type;
                                    if (is_alias)
                                        column_name_and_type = all_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, selected_column);
                                    if (!column_name_and_type)
                                        column_name_and_type = all_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, selected_column);
                                    if (!column_name_and_type)
                                        continue;
                                    const auto name_in_storage = column_name_and_type->getNameInStorage();
                                    if (name_in_storage == command.column_name)
                                        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot drop column {}, because column {} depends on it", backQuote(command.column_name), backQuote(column.name));
                                    if (is_alias || !followed_aliases.insert(name_in_storage).second)
                                        continue;
                                    const auto & used_column = checked_columns.get(name_in_storage);
                                    if (used_column.default_desc.kind == ColumnDefaultKind::Alias && used_column.default_desc.expression)
                                        to_analyze.push_back(used_column.default_desc.expression);
                                }
                            }
                        }
                    }
                }
                if (command.clear)
                {
                    /// A replayed entry may have been committed by a server that did not check the members of the group.
                    if (all_columns.has(command.column_name) || isSecondaryDDLReplay(context))
                        cleared_columns.insert(command.column_name);
                    else
                    {
                        /// The members of a group are not always adjacent: `ADD COLUMN n.c` appends `n.c`.
                        const String prefix = command.column_name + ".";
                        for (const auto & column : all_columns)
                            if (column.name.starts_with(prefix))
                                cleared_columns.insert(column.name);
                    }
                }
                if (!command.clear && !command.partition)
                {
                    all_columns.remove(command.column_name);
                    const auto column_is_gone = [&](const String & name) { return !all_columns.has(name) && !all_columns.hasNested(name); };
                    std::erase_if(new_default_columns, column_is_gone);
                    std::erase_if(
                        defaults_to_check,
                        [&](const DefaultToCheck & default_to_check) { return column_is_gone(default_to_check.column_name); });
                }
            }
            else if (!command.if_exists)
            {
                 auto message = PreformattedMessage::create(
                    "Wrong column name. Cannot find column {} to drop", backQuote(command.column_name));
                all_columns.appendHintsMessage(message.text, command.column_name);
                throw Exception(std::move(message), ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK);
            }
        }
        else if (command.type == AlterCommand::COMMENT_COLUMN)
        {
            if (!all_columns.has(command.column_name))
            {
                if (!command.if_exists)
                {
                    auto message = PreformattedMessage::create(
                        "Wrong column name. Cannot find column {} to comment", backQuote(command.column_name));
                    all_columns.appendHintsMessage(message.text, command.column_name);
                    throw Exception(std::move(message), ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK);
                }
            }
        }
        else if (command.type == AlterCommand::RESET_SETTING)
        {
            if (!metadata->hasSettingsChanges())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot alter settings, because table engine doesn't support settings changes");
        }
        else if (command.type == AlterCommand::RENAME_COLUMN)
        {
           for (size_t j = i + 1; j < size(); ++j)
           {
               auto next_command = (*this)[j];
               if (next_command.type == AlterCommand::RENAME_COLUMN)
               {
                   if (next_command.column_name == command.rename_to)
                       throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Transitive renames in a single ALTER query are not allowed (don't make sense)");
                   if (next_command.column_name == command.column_name)
                       throw Exception(
                           ErrorCodes::BAD_ARGUMENTS,
                           "Cannot rename column '{}' to two different names in a single ALTER query",
                           backQuote(command.column_name));
               }
           }

            /// TODO Implement nested rename
            if (all_columns.hasNested(command.column_name))
            {
                bool skip = false;
                if (auto merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load))
                    skip = !(*merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets];
                if (!skip)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot rename whole Nested struct");
            }

            if (!all_columns.has(command.column_name))
            {
                if (!command.if_exists)
                {
                    auto message = PreformattedMessage::create(
                       "Wrong column name. Cannot find column {} to rename", backQuote(command.column_name));
                    all_columns.appendHintsMessage(message.text, command.column_name);
                    throw Exception(std::move(message), ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK);
                }
                continue;
            }

            if (all_columns.has(command.rename_to))
                throw Exception(ErrorCodes::DUPLICATE_COLUMN,
                    "Cannot rename to {}: column with this name already exists", backQuote(command.rename_to));

            if (virtuals.tryGet(command.rename_to, VirtualsKind::Persistent, VirtualsMaterializationPlace::All))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot rename to {}: this column name is reserved for persistent virtual column", backQuote(command.rename_to));

            if (all_columns.get(command.column_name).default_desc.kind == ColumnDefaultKind::Ephemeral
                && virtuals.tryGet(command.rename_to, VirtualsKind::Ephemeral, VirtualsMaterializationPlace::All))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot rename ephemeral column to {}: it conflicts with a virtual column of the same name",
                    backQuote(command.rename_to));

            if (reject_reserved_names && virtuals.has(command.rename_to))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                    "Cannot rename to {}: this column name is reserved for a virtual column. "
                    "Use another name or enable the setting `allow_reserved_column_names`",
                    backQuote(command.rename_to));

            if (cleared_columns.contains(command.column_name))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot rename and clear the same column {} "
                                                             "in a single ALTER query", backQuote(command.column_name));

            if (modified_columns.contains(column_name))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot rename and modify the same column {} "
                                                             "in a single ALTER query", backQuote(column_name));

            String from_nested_table_name = Nested::extractTableName(command.column_name);
            String to_nested_table_name = Nested::extractTableName(command.rename_to);
            bool from_nested = from_nested_table_name != command.column_name;
            bool to_nested = to_nested_table_name != command.rename_to;

            /// When share_nested_offsets is disabled, dotted-name columns are independent
            /// and not part of a Nested group, so they can be freely renamed.
            if (auto merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load))
            {
                if (!(*merge_tree->getSettings())[MergeTreeSetting::share_nested_offsets])
                {
                    from_nested = false;
                    to_nested = false;
                }
            }

            if (new_default_columns.erase(command.column_name))
                new_default_columns.insert(command.rename_to);

            if (auto it = std::ranges::find(defaults_to_check, command.column_name, &DefaultToCheck::column_name);
                it != defaults_to_check.end())
                it->column_name = command.rename_to;

            if (from_nested && to_nested)
            {
                if (from_nested_table_name != to_nested_table_name)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot rename column from one nested name to another");
                all_columns.rename(command.column_name, command.rename_to);
                renamed_columns.emplace(command.column_name);
                renamed_columns.emplace(command.rename_to);
            }
            else if (!from_nested && !to_nested)
            {
                all_columns.rename(command.column_name, command.rename_to);
                renamed_columns.emplace(command.column_name);
                renamed_columns.emplace(command.rename_to);
            }
            else
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot rename column from nested struct to normal column and vice versa");
            }
        }
        else if (command.type == AlterCommand::REMOVE_TTL && !metadata->hasAnyTableTTL())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table doesn't have any table TTL expression, cannot remove");
        }
        else if (command.type == AlterCommand::REMOVE_SAMPLE_BY && !metadata->hasSamplingKey())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table doesn't have SAMPLE BY, cannot remove");
        }

        /// Collect default expressions for MODIFY and ADD commands
        if (command.type == AlterCommand::MODIFY_COLUMN || command.type == AlterCommand::ADD_COLUMN)
        {
            if (command.ttl)
                columns_with_new_ttl.insert(column_name);

            if (command.default_expression)
            {
                DataTypePtr data_type_ptr;
                /// If we modify default, but not type.
                if (!command.data_type) /// it's not ADD COLUMN, because we cannot add column without type
                    data_type_ptr = all_columns.get(column_name).type;
                else
                    data_type_ptr = command.data_type;

                erase_default_to_check(column_name);
                defaults_to_check.emplace_back(
                    column_name, command.default_expression, data_type_ptr, command.default_kind, /*from_query=*/true);
            } /// if we change data type for column with default
            else if (all_columns.has(column_name) && command.data_type)
            {
                const auto & column_in_table = all_columns.get(column_name);
                /// Column doesn't have a default, nothing to check
                if (!column_in_table.default_desc.expression)
                    continue;

                erase_default_to_check(column_name);
                defaults_to_check.emplace_back(
                    column_name,
                    column_in_table.default_desc.expression,
                    command.data_type,
                    column_in_table.default_desc.kind,
                    /*from_query=*/new_default_columns.contains(column_name));
            }
        }
    }

    /// Default expressions that the query defines for added/modified columns
    ASTPtr default_expr_list = make_intrusive<ASTExpressionList>();
    /// Existing default expressions of the columns whose type the query modifies
    ASTPtr stored_default_expr_list = make_intrusive<ASTExpressionList>();

    for (const auto & default_to_check : defaults_to_check)
    {
        auto & list = default_to_check.from_query ? default_expr_list : stored_default_expr_list;
        const auto tmp_column_name = default_to_check.column_name + "_tmp_alter" + toString(randomSeed());

        /// The conversion holds its own copy of the default expression rather than referring to the
        /// alias of the expression below, for the reason explained in `getDefaultExpressionInfoInto`:
        /// referring to it made every error inside the default expression surface as a failure to
        /// resolve a synthetic name the user has never seen.
        list->children.emplace_back(setAlias(
            addTypeConversionToAST(default_to_check.expression->clone(), default_to_check.type->getName()), default_to_check.column_name));

        list->children.emplace_back(setAlias(default_to_check.expression->clone(), tmp_column_name));

        const bool computed_at_insert
            = default_to_check.kind == ColumnDefaultKind::Default || default_to_check.kind == ColumnDefaultKind::Materialized;
        if (default_to_check.from_query && computed_at_insert)
            background_default_expr_list->children.emplace_back(setAlias(default_to_check.expression->clone(), tmp_column_name));
        if (defaults_evaluated_at_insert_time && computed_at_insert)
            insert_time_default_columns.insert(default_to_check.column_name);
    }

    /// A column TTL resets the column to its final default in merges.
    for (const auto & column_name : columns_with_new_ttl)
    {
        if (!all_columns.has(column_name))
            continue;

        const auto & default_desc = all_columns.get(column_name).default_desc;
        if (default_desc.expression
            && (default_desc.kind == ColumnDefaultKind::Default || default_desc.kind == ColumnDefaultKind::Materialized))
            background_default_expr_list->children.emplace_back(
                setAlias(default_desc.expression->clone(), column_name + "_tmp_ttl_default"));
    }

    /// Parameterized views do not have 'columns' in their metadata
    bool is_parameterized_view = table->as<StorageView>() && table->as<StorageView>()->isParameterizedView();

    if (!is_parameterized_view && all_columns.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot DROP or CLEAR all columns");

    validateColumnsDefaultsAndGetSampleBlock(
        default_expr_list,
        all_columns.getAll(),
        context,
        insert_time_default_columns,
        reject_always_failing_defaults);

    /// The existing defaults were checked against the settings of the query that defined them, so the aggregates in them are
    /// not checked against the codec settings of this query (`IAggregateFunction::checkAllowedBySettings`).
    if (!stored_default_expr_list->children.empty())
    {
        auto stored_defaults_context = createContextForStoredDefinition(context);
        validateColumnsDefaultsAndGetSampleBlock(
            stored_default_expr_list,
            all_columns.getAll(),
            stored_defaults_context,
            insert_time_default_columns,
            reject_always_failing_defaults);
    }

    /// A replica replaying the `ALTER` of a Replicated database does not repeat the check.
    auto txn = context->getZooKeeperMetadataTransaction();
    if (!background_default_expr_list->children.empty() && castStorage<MergeTreeData>(table, DeferredTable::Load)
        && (!txn || txn->isInitialQuery()))
    {
        auto background_context = Context::createCopy(context);
        background_context->setAnalyzingBackgroundExpressions(true);
        validateColumnsDefaultsAndGetSampleBlock(background_default_expr_list, all_columns.getAll(), background_context, {});
    }
}

bool AlterCommands::hasNonReplicatedAlterCommand() const
{
    return std::any_of(begin(), end(), [](const AlterCommand & c) { return c.isSettingsAlter() || c.isCommentAlter(); });
}

bool AlterCommands::areNonReplicatedAlterCommands() const
{
    return std::all_of(begin(), end(), [](const AlterCommand & c) { return c.isSettingsAlter() || c.isCommentAlter(); });
}

bool AlterCommands::isSettingsAlter() const
{
    return std::all_of(begin(), end(), [](const AlterCommand & c) { return c.isSettingsAlter(); });
}

bool AlterCommands::anyOnLocalGroup() const
{
    return std::ranges::any_of(*this, &AlterCommand::on_local_group);
}

void AlterCommands::applySettingsCommands(SettingsChanges & changes) const
{
    for (const auto & command : *this)
    {
        /// The resets first, as within one command.
        std::erase_if(changes, [&](const SettingChange & change)
        {
            return std::ranges::any_of(command.settings_resets, [&](const String & name) { return isSameSetting(change.name, name); });
        });

        for (const auto & change : command.settings_changes)
        {
            auto it = std::ranges::find_if(changes, [&](const SettingChange & existing) { return isSameSetting(existing.name, change.name); });
            if (it != changes.end())
                *it = change;
            else
                changes.push_back(change);
        }
    }
}

bool AlterCommands::isCommentAlter() const
{
    return std::all_of(begin(), end(), [](const AlterCommand & c) { return c.isCommentAlter(); });
}

static MutationCommand createMaterializeTTLCommand()
{
    MutationCommand command;
    auto ast = make_intrusive<ASTAlterCommand>();
    ast->type = ASTAlterCommand::MATERIALIZE_TTL;
    command.type = MutationCommand::MATERIALIZE_TTL;
    command.ast_text = ast->formatWithSecretsOneLine();
    return command;
}

MutationCommands AlterCommands::getMutationCommands(StorageInMemoryMetadata metadata, bool materialize_ttl, ContextPtr context, bool with_alters, bool share_nested_offsets) const
{
    /// Save a copy of the original metadata before applying commands.
    /// We need it for isTTLAlter check below, because apply() updates TTL in metadata,
    /// making it impossible to detect TTL changes afterwards.
    const StorageInMemoryMetadata original_metadata = metadata;

    /// Remove implicit statistics before applying commands to the metadata copy.
    /// This is needed because `getMutationCommands` may be called before `removeImplicitStatistics`
    /// in the ALTER flow (e.g. in StorageMergeTree::alter), and applying ADD_STATISTICS
    /// to metadata that already contains auto-added statistics would throw a duplicate error.
    removeImplicitStatistics(metadata.columns);

    const auto & settings = context->getSettingsRef();
    const UInt64 max_parser_depth = settings[Setting::max_parser_depth];
    const UInt64 max_parser_backtracks = settings[Setting::max_parser_backtracks];

    MutationCommands result;
    for (const auto & alter_cmd : *this)
    {
        if (auto mutation_cmd = alter_cmd.tryConvertToMutationCommand(metadata, context, share_nested_offsets); mutation_cmd)
        {
            result.push_back(*mutation_cmd);
        }
        else if (with_alters)
        {
            result.push_back(MutationCommand{
                .ast_text = alter_cmd.ast->formatWithSecretsOneLine(),
                .max_parser_depth = max_parser_depth,
                .max_parser_backtracks = max_parser_backtracks,
                .type = MutationCommand::Type::ALTER_WITHOUT_MUTATION,
                .has_partition = isCommandScopedToPartitions(alter_cmd.ast->as<const ASTAlterCommand &>()),
            });
        }
    }

    if (materialize_ttl)
    {
        for (const auto & alter_cmd : *this)
        {
            if (alter_cmd.isTTLAlter(original_metadata))
            {
                result.push_back(createMaterializeTTLCommand());
                break;
            }
        }
    }

    return result;
}

}
