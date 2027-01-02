#include <thread>
#include <Storages/StorageMaterializedView.h>

#include <Storages/ColumnDefault.h>
#include <Storages/MaterializedView/RefreshTask.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>

#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTStreamSettings.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Parsers/queryNormalization.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>

#include <Access/Common/AccessFlags.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Access/EnabledRowPolicies.h>
#include <Compression/CompressionFactory.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/IDatabase.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterDropQuery.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InterpreterRenameQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <Interpreters/QueryMetadataCache.h>
#include <Interpreters/TemporaryReplaceTableName.h>
#include <Interpreters/getHeaderForProcessingStage.h>
#include <Interpreters/getTableExpressions.h>
#include <Interpreters/misc.h>
#include <Interpreters/executeQuery.h>

#include <Storages/AlterCommands.h>
#include <Storages/StorageBuffer.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSet.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/SelectQueryDescription.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>

#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/Pipe.h>
#include <Common/quoteString.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>
#include <Common/randomSeed.h>
#include <Core/UUID.h>

#include <Backups/BackupEntriesCollector.h>

#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedCatalogIntentions.h>
#include <Interpreters/SharedDatabaseCatalog.h>
#endif

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 log_queries_cut_to_length;
    extern const SettingsMap additional_table_filters;
    extern const SettingsString additional_result_filter;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsDouble limit;
    extern const SettingsDouble offset;
    extern const SettingsOverflowMode distinct_overflow_mode;
    extern const SettingsOverflowModeGroupBy group_by_overflow_mode;
    extern const SettingsOverflowMode join_overflow_mode;
    extern const SettingsOverflowMode result_overflow_mode;
    extern const SettingsOverflowMode set_overflow_mode;
    extern const SettingsOverflowMode sort_overflow_mode;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsOverflowMode timeout_overflow_mode_leaf;
    extern const SettingsOverflowMode transfer_overflow_mode;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 max_materialized_views_count_for_table;
    extern const ServerSettingsUInt64 startup_mv_delay_ms;
}

namespace RefreshSetting
{
    extern const RefreshSettingsBool all_replicas;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_QUERY;
    extern const int QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW;
    extern const int TOO_MANY_MATERIALIZED_VIEWS;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int HAVE_DEPENDENT_OBJECTS;
}

namespace ActionLocks
{
    extern const StorageActionBlockType ViewRefresh;
    extern const StorageActionBlockType ViewRefreshPause;
}

String StorageMaterializedView::generateInnerTableName(const StorageID & view_id)
{
    if (view_id.hasUUID())
        return ".inner_id." + toString(view_id.uuid);
    return ".inner." + view_id.getTableName();
}

/// Remove columns from target_header that does not exist in src_header
static void removeNonCommonColumns(const Block & src_header, Block & target_header)
{
    std::set<size_t> target_only_positions;
    for (const auto & column : target_header)
    {
        if (!src_header.has(column.name))
            target_only_positions.insert(target_header.getPositionByName(column.name));
    }
    target_header.erase(target_only_positions);
}

namespace
{
    void checkTargetTableHasQueryOutputColumns(const ColumnsDescription & target_table_columns, const ColumnsDescription & select_query_output_columns)
    {
        for (const auto & column : select_query_output_columns)
            if (!target_table_columns.has(column.name))
                throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "Column {} does not exist in the materialized view's inner table", column.name);
    }

    bool selectReadsView(const StorageID & view_id, const ASTPtr & select_with_union, const ContextPtr & context)
    {
        /// Qualified as outside this session, where the name of a temporary table is a table of the view's database.
        /// No current database: a recursive CTE stays unqualified. No `table_name`: it would be dropped from the result.
        ASTPtr select_copy = select_with_union->clone();
        AddDefaultDatabaseVisitor(context->getGlobalContext(), view_id.database_name).visit(select_copy);
        auto referenced_tables = getDependenciesFromCreateQuery(
            context, /*table_name=*/{}, select_copy, /*current_database=*/"").dependencies;
        return referenced_tables.contains(view_id.getQualifiedName());
    }

    bool selectReadsStream(const IAST & ast)
    {
        const auto * table_expression = ast.as<ASTTableExpression>();
        if (table_expression && table_expression->stream_settings)
            return true;

        return std::ranges::any_of(ast.children, [](const ASTPtr & child) { return selectReadsStream(*child); });
    }

    /// Returns nullptr instead of throwing when `can_throw` is false.
    ASTTableExpression * tryGetIncrementalSourceTableExpression(const ASTPtr & select_with_union, bool can_throw)
    {
        auto * union_query = select_with_union->as<ASTSelectWithUnionQuery>();
        if (!union_query || !union_query->list_of_selects || union_query->list_of_selects->children.size() != 1)
        {
            if (!can_throw)
                return nullptr;
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incremental refresh requires a single SELECT query");
        }

        auto * select = union_query->list_of_selects->children[0]->as<ASTSelectQuery>();
        if (!select)
        {
            if (!can_throw)
                return nullptr;
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incremental refresh requires a plain SELECT query");
        }

        auto tables = select->tables();
        if (!tables || tables->children.size() != 1)
        {
            if (!can_throw)
                return nullptr;
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incremental refresh requires exactly one source table (no joins)");
        }

        auto * table_element = tables->children[0]->as<ASTTablesInSelectQueryElement>();
        if (!table_element || !table_element->table_expression)
        {
            if (!can_throw)
                return nullptr;
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incremental refresh requires a source table");
        }

        auto * table_expr = table_element->table_expression->as<ASTTableExpression>();
        if (!table_expr || !table_expr->database_and_table_name)
        {
            if (!can_throw)
                return nullptr;
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incremental refresh source must be a table, not a subquery or table function");
        }

        return table_expr;
    }

    ASTTableExpression & getIncrementalSourceTableExpression(const ASTPtr & select_with_union)
    {
        return *tryGetIncrementalSourceTableExpression(select_with_union, /*can_throw*/ true);
    }

    size_t countTableExpressions(const IAST & ast)
    {
        size_t count = ast.as<ASTTableExpression>() ? 1 : 0;
        for (const auto & child : ast.children)
            count += countTableExpressions(*child);
        return count;
    }

    /// Collects the aliases of the outer query. An alias of a nested `SELECT` (e.g. `1 IN (SELECT 1 AS lookup)`) is not
    /// visible in the outer query, so it must not make `k IN lookup` there look like a reference to an alias, while
    /// the analyzer reads the table `lookup`. The aliases of table expressions are skipped for the same reason: they
    /// are not expressions. An `IN` in a nested `SELECT` that refers to an alias of that `SELECT` is then rejected if
    /// a table with that name exists, which fails closed. The aliases in the body of a lambda are skipped too: the analyzer
    /// scopes them to the lambda, so `arrayMap(x -> (x AS lookup), [1])` does not make an outer `k IN lookup` an alias.
    void collectAliases(const IAST & ast, NameSet & aliases, bool is_root = true)
    {
        if (!is_root && (ast.as<ASTSelectWithUnionQuery>() || ast.as<ASTSelectQuery>() || ast.as<ASTTableExpression>()))
            return;
        if (const auto * function = ast.as<ASTFunction>(); function && function->name == "lambda")
            return;
        if (auto alias = ast.tryGetAlias(); !alias.empty())
            aliases.insert(alias);
        for (const auto & child : ast.children)
            collectAliases(*child, aliases, /* is_root= */ false);
    }

    /// The names that the right side of `IN` may refer to without naming another table: the columns of the source
    /// (also qualified with the name or the alias of the source) and the aliases of the query. The analyzer resolves
    /// the identifier as an expression first, and only then as a table.
    struct InOperandScope
    {
        NameSet aliases;
        NameSet source_qualifiers;
        ColumnsDescription source_columns;
    };

    /// Whether the identifier on the right side of `IN` names a table and not a column or an alias of the query.
    bool isTableOperand(const ASTIdentifier & identifier, const InOperandScope & scope, const ContextPtr & context)
    {
        const auto & parts = identifier.name_parts;
        if (parts.empty() || parts.size() > 2)
            return false;

        /// Whether the name resolves to a column or a subcolumn of the source, e.g. `allowed`, `tuple.x` or `json.ids`.
        auto is_source_column = [&](const String & name)
        {
            if (scope.source_columns.hasColumnOrSubcolumn(GetColumnsOptions::All, name))
                return true;
            /// Any path of a type with dynamic subcolumns (e.g. `JSON`) is its subcolumn.
            const auto dot = name.find('.');
            if (dot == String::npos)
                return false;
            const auto column = scope.source_columns.tryGetColumn(GetColumnsOptions::All, name.substr(0, dot));
            return column && column->type->hasDynamicSubcolumns();
        };

        if (parts.size() == 1)
        {
            /// An alias of the query or a column of the source.
            if (scope.aliases.contains(parts[0]) || is_source_column(parts[0]))
                return false;
        }
        else
        {
            /// A subcolumn of the source, or a column of the source qualified with its name or alias, e.g. `src.allowed`.
            /// Only the whole name tells it from a table: the analyzer reads the table `d.lookup` also when the source
            /// has the column `d` (without the subcolumn `lookup`), or when the database `d` has the name of the source.
            /// The first part of the name that is an alias of the query is not enough either: if the table exists,
            /// it is considered to be read, because a refresh that silently loses rows is worse than a rejected definition.
            if (is_source_column(identifier.name()))
                return false;
            if (scope.source_qualifiers.contains(parts[0]) && is_source_column(parts[1]))
                return false;
        }

        StorageID table_id = parts.size() == 2 ? StorageID(parts[0], parts[1]) : StorageID("", parts[0]);
        table_id = context->tryResolveStorageID(table_id);
        return !table_id.database_name.empty() && DatabaseCatalog::instance().isTableExist(table_id, context);
    }

    /// Finds a table that the query reads not through a table expression: `x IN table` (also `GLOBAL IN` and the other
    /// variants of `IN`) and `joinGet`. Returns its name for the error message.
    std::optional<String> findTableOperand(const IAST & ast, const InOperandScope & scope, const ContextPtr & context)
    {
        if (const auto * function = ast.as<ASTFunction>())
        {
            const auto * arguments = function->arguments ? function->arguments->as<ASTExpressionList>() : nullptr;
            if (functionIsJoinGet(function->name))
                return function->name;

            if (functionIsInOrGlobalInOperator(function->name) && arguments && arguments->children.size() > 1)
            {
                const auto & operand = arguments->children[1];
                /// `AddDefaultDatabaseVisitor` turns the identifier into `ASTTableIdentifier` (qualified with the database if
                /// it is short) unless it is an alias of the query, so the form of the AST does not tell a table from a column.
                const ASTIdentifier * identifier = operand->as<ASTTableIdentifier>();
                if (!identifier)
                    identifier = operand->as<ASTIdentifier>();
                if (identifier && isTableOperand(*identifier, scope, context))
                    return identifier->name();
            }
        }

        for (const auto & child : ast.children)
            if (auto table = findTableOperand(*child, scope, context))
                return table;
        return {};
    }

    void validateIncrementalDefinition(const ASTPtr & select_with_union, const ContextPtr & context)
    {
        auto & source_table_expr = getIncrementalSourceTableExpression(select_with_union);

        /// The cursor advances only on the source, so any other table (a JOIN or a subquery) would silently diverge from a full refresh.
        if (countTableExpressions(*select_with_union) != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Incremental refresh requires exactly one source table, but the query references other tables (in a JOIN or a subquery)");

        /// The same for a table read by `IN table` or `joinGet`: the rows that the first refresh filtered out with
        /// the old contents of the table would never be reconsidered after the table changes.
        InOperandScope in_operand_scope;
        collectAliases(*select_with_union->as<ASTSelectWithUnionQuery &>().list_of_selects->children.at(0), in_operand_scope.aliases);
        if (const auto * source_identifier = source_table_expr.database_and_table_name->as<ASTTableIdentifier>())
        {
            const auto source_id = context->tryResolveStorageID(source_identifier->getTableId());
            in_operand_scope.source_qualifiers.insert(source_id.table_name);
            if (auto alias = source_table_expr.database_and_table_name->tryGetAlias(); !alias.empty())
                in_operand_scope.source_qualifiers.insert(alias);
            if (auto source_table = DatabaseCatalog::instance().tryGetTable(source_id, context))
            {
                const auto source_metadata = source_table->getInMemoryMetadataPtr(context, false);
                in_operand_scope.source_columns = source_metadata->getColumns();
            }
        }
        if (auto table = findTableOperand(*select_with_union, in_operand_scope, context))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Incremental refresh requires exactly one source table, but the query references another table ({}) in `IN` or `joinGet`",
                *table);

        /// An `ALIAS` column of the source is expanded into its expression only by the analyzer, after this check,
        /// so a `joinGet` or `IN table` in it is not visible in the query. The same holds for a `DEFAULT` or
        /// `MATERIALIZED` column: a part written before the column was added does not contain it, and its expression
        /// is evaluated while reading the part. Reject a source with such a column, also when the query does not seem
        /// to use it: the analyzer can reach it through other `ALIAS` columns, and a refresh that silently loses rows
        /// is worse than a rejected definition.
        if (const auto * source_identifier = source_table_expr.database_and_table_name->as<ASTTableIdentifier>())
        {
            const auto source_id = context->tryResolveStorageID(source_identifier->getTableId());
            auto alias_context = Context::createCopy(context);
            if (!source_id.database_name.empty())
                alias_context->setCurrentDatabase(source_id.database_name);
            InOperandScope alias_scope;
            alias_scope.source_qualifiers.insert(source_id.table_name);
            alias_scope.source_columns = in_operand_scope.source_columns;
            for (const auto & column : in_operand_scope.source_columns)
            {
                const auto kind = column.default_desc.kind;
                if ((kind != ColumnDefaultKind::Alias && kind != ColumnDefaultKind::Default && kind != ColumnDefaultKind::Materialized)
                    || !column.default_desc.expression)
                    continue;
                if (auto table = findTableOperand(*column.default_desc.expression, alias_scope, alias_context))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Incremental refresh requires exactly one source table, but the `{}` column {} of the source "
                        "references another table ({}) in `IN` or `joinGet`",
                        toString(kind), backQuoteIfNeed(column.name), *table);
            }
        }

        /// A streaming read reports the cursor after all the rows of the bounded stream, also when the query does not
        /// need the rest of them (see `MergeTreeBoundedStream::handleShutdown`). A `LIMIT` stops the read while
        /// the rest of the rows still belongs to the result of the query over the whole source, so these rows would
        /// never be appended. Operations like `DISTINCT` and `LIMIT BY` stop the read only when the rest of the rows
        /// cannot change the result, so they are allowed.
        const auto & select = *select_with_union->as<ASTSelectWithUnionQuery &>().list_of_selects->children[0]->as<ASTSelectQuery>();
        if (select.limitLength() || select.limitOffset() || select.limitAfter() || select.limitUntil())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "LIMIT and OFFSET are not supported in the query of an incremental refresh");
        /// The `SETTINGS` clause of the query is not applied to the context when the view is created. Apply it to
        /// a copy of the context in the same way as the refresh does, so that a `profile` in the clause is resolved
        /// to the settings of the profile, and a setting that the clause resets with `= DEFAULT` (e.g. after a profile)
        /// has its default value: the query runs with them, and not with the changes as they are written.
        auto settings_context = Context::createCopy(context);
        if (const auto & select_settings = select.settings())
            InterpreterSetQuery(select_settings, settings_context).executeForCurrentContext(/* ignore_setting_constraints= */ true);
        const Settings & query_settings = settings_context->getSettingsRef();

        if (query_settings[Setting::limit] != 0 || query_settings[Setting::offset] != 0)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The settings `limit` and `offset` are not supported in the query of an incremental refresh");

        /// With the overflow mode `break` (or `any` for `group_by_overflow_mode`), a query that reaches a limit
        /// finishes successfully with a partial result, while the read reports the cursor after all the rows of the
        /// bounded stream: the rows that were not read (or not passed further, or not aggregated) would never be
        /// appended. Only the mode `throw` is allowed: the refresh fails and the cursor stays in place.
        /// `read_overflow_mode` and `read_overflow_mode_leaf` are the exception: a streaming read applies
        /// `max_rows_to_read` and `max_bytes_to_read` to its read rounds (see `ReadBudget`), so it stops between
        /// the rounds and reports the cursor after the rows it has read, and the next refresh continues from there.
        auto check_overflow_mode = [](const char * name, OverflowMode mode)
        {
            if (mode != OverflowMode::THROW)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "The setting `{}` = '{}' is not supported in the query of an incremental refresh, "
                    "because a partial result would lose the rows of the source; only 'throw' is allowed",
                    name, mode == OverflowMode::BREAK ? "break" : "any");
        };
        check_overflow_mode("group_by_overflow_mode", query_settings[Setting::group_by_overflow_mode]);
        check_overflow_mode("sort_overflow_mode", query_settings[Setting::sort_overflow_mode]);
        check_overflow_mode("result_overflow_mode", query_settings[Setting::result_overflow_mode]);
        check_overflow_mode("timeout_overflow_mode", query_settings[Setting::timeout_overflow_mode]);
        check_overflow_mode("timeout_overflow_mode_leaf", query_settings[Setting::timeout_overflow_mode_leaf]);
        check_overflow_mode("set_overflow_mode", query_settings[Setting::set_overflow_mode]);
        check_overflow_mode("join_overflow_mode", query_settings[Setting::join_overflow_mode]);
        check_overflow_mode("transfer_overflow_mode", query_settings[Setting::transfer_overflow_mode]);
        check_overflow_mode("distinct_overflow_mode", query_settings[Setting::distinct_overflow_mode]);

        /// The filters of `additional_table_filters` and `additional_result_filter` (also when they come from a profile)
        /// and the row policies of the source are added to the query only by the analyzer, after the check above,
        /// so an `IN table` or `joinGet` in them is not visible in the query. They are checked here, both when
        /// the view is created and on every refresh, because the settings and the row policies can change in between.
        /// A SQL function is expanded into its body only by the analyzer, so the body is expanded here first (the query
        /// of the view itself is expanded when the view is created). A subquery of the filter reads another table as well.
        auto check_filter = [&](const ASTPtr & filter_ast, const InOperandScope & scope, const String & description)
        {
            if (!filter_ast)
                return;
            ASTPtr filter = filter_ast->clone();
            if (!UserDefinedSQLFunctionFactory::instance().empty())
                UserDefinedSQLFunctionVisitor::visit(filter, settings_context);
            if (countTableExpressions(*filter) != 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Incremental refresh requires exactly one source table, but {} references other tables (in a subquery)",
                    description);
            if (auto table = findTableOperand(*filter, scope, settings_context))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Incremental refresh requires exactly one source table, but {} references another table ({}) in `IN` or `joinGet`",
                    description, *table);
        };
        auto parse_filter = [&](const String & filter)
        {
            ParserExpression parser;
            return parseQuery(parser, filter.data(), filter.data() + filter.size(), "additional filter",
                query_settings[Setting::max_query_size], query_settings[Setting::max_parser_depth],
                query_settings[Setting::max_parser_backtracks]);
        };

        /// A filter of the source sees its columns, but not the aliases of the query.
        InOperandScope source_filter_scope;
        source_filter_scope.source_qualifiers = in_operand_scope.source_qualifiers;
        source_filter_scope.source_columns = in_operand_scope.source_columns;

        if (const auto * source_identifier = source_table_expr.database_and_table_name->as<ASTTableIdentifier>())
        {
            const auto source_id = settings_context->tryResolveStorageID(source_identifier->getTableId());
            const auto source_alias = source_table_expr.database_and_table_name->tryGetAlias();

            /// Match the filters in the same way as the analyzer does (see `parseAdditionalFilterAstIfNeeded`), but
            /// a short name of the table matches regardless of the current database, to fail closed.
            for (const auto & additional_filter : query_settings[Setting::additional_table_filters].value)
            {
                const auto & tuple = additional_filter.safeGet<Tuple>();
                const auto & table = tuple.at(0).safeGet<String>();
                const auto & filter = tuple.at(1).safeGet<String>();
                if ((!source_alias.empty() && table == source_alias) || table == source_id.getTableName()
                    || table == source_id.getFullNameNotQuoted())
                    check_filter(parse_filter(filter), source_filter_scope,
                        fmt::format("the filter of `additional_table_filters` for {}", table));
            }

            if (!source_id.database_name.empty())
            {
                if (auto row_policy_filter = settings_context->getRowPolicyFilter(
                        source_id.database_name, source_id.table_name, RowPolicyFilterType::SELECT_FILTER))
                    check_filter(row_policy_filter->expression, source_filter_scope, "a row policy of the source");
            }
        }

        if (const auto & result_filter = query_settings[Setting::additional_result_filter].value; !result_filter.empty())
            check_filter(parse_filter(result_filter), in_operand_scope, "the filter of `additional_result_filter`");

        const auto * identifier = source_table_expr.database_and_table_name->as<ASTTableIdentifier>();
        if (!identifier)
            return;
        auto source = DatabaseCatalog::instance().tryGetTable(context->tryResolveStorageID(identifier->getTableId()), context);
        if (!source)
            return;

        /// The source engine must support STREAM, otherwise every refresh would re-scan and re-append the whole source.
        if (!source->supportsStreaming())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Incremental refresh source table {} has engine {}, which does not support streaming",
                source->getStorageID().getNameForLogs(), source->getName());

        /// The refresh resumes from the cursor that the read reports through `Context::getStreamingCursor`. A source
        /// that supports STREAM but does not report the cursor would be read from the beginning on every refresh,
        /// appending the same rows again.
        if (!source->reportsStreamingCursor())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Incremental refresh source table {} has engine {}, which does not report the cursor of a streaming read",
                source->getStorageID().getNameForLogs(), source->getName());

        /// The cursor is expressed in _block_number/_block_offset, stable across merges only when these are persisted.
        const auto * merge_tree = castStorage<MergeTreeData>(source, DeferredTable::Load).get();
        if (merge_tree)
        {
            if (merge_tree->merging_params.mode != MergeTreeData::MergingParams::Ordinary)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Incremental refresh source table {} uses a merging engine that rewrites historical rows on merge; only plain MergeTree is supported",
                    source->getStorageID().getNameForLogs());

            const auto settings = merge_tree->getSettings();
            if (!(*settings)[MergeTreeSetting::enable_block_number_column] || !(*settings)[MergeTreeSetting::enable_block_offset_column])
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Incremental refresh source table {} must set enable_block_number_column = 1 and enable_block_offset_column = 1",
                    source->getStorageID().getNameForLogs());
        }
    }

    /// Attach `STREAM BOUNDED UNORDERED [CURSOR {...}]` to the single source table of an incremental refresh's
    /// SELECT, so each refresh reads only the safe snapshot committed since `stream_cursor` (null on the first refresh).
    void injectIncrementalStreamModifier(const ASTPtr & select_with_union, const CursorTreeNodePtr & stream_cursor)
    {
        auto & table_expr = getIncrementalSourceTableExpression(select_with_union);

        auto stream_settings = make_intrusive<ASTStreamSettings>();
        stream_settings->setSubscribeForUpdates(false);   /// BOUNDED: read the first safe snapshot and finish.
        stream_settings->setUnordered(true);              /// UNORDERED: skip the commit-order sort.
        if (stream_cursor)
            stream_settings->setCursor(stream_cursor);

        table_expr.stream_settings = stream_settings;
        table_expr.children.push_back(stream_settings);
    }
}

StorageMaterializedView::StorageMaterializedView(
    const StorageID & table_id_,
    ContextPtr local_context,
    const ASTCreateQuery & query,
    const ColumnsDescription & columns_,
    LoadingStrictnessLevel mode,
    const String & comment,
    bool is_restore_from_backup)
    : StorageWithCommonVirtualColumns(table_id_), WithMutableContext(local_context->getGlobalContext())
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);

    if (query.sql_security)
        storage_metadata.setSQLSecurity(query.sql_security->as<ASTSQLSecurity &>());

    /// Materialized view doesn't support SQL SECURITY INVOKER.
    if (storage_metadata.sql_security_type == SQLSecurityType::INVOKER)
        throw Exception(ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW, "SQL SECURITY INVOKER can't be specified for MATERIALIZED VIEW");

    storage_metadata.addDefinerDependency(table_id_);

    if (!query.select)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "SELECT query is not specified for {}", getName());

    /// If the destination table is not set, use inner table
    auto to_table_id = query.getTargetTableID(ViewTarget::To);
    has_inner_table = to_table_id.empty();
    auto to_inner_uuid = query.getTargetInnerUUID(ViewTarget::To);
    auto * to_table_engine = query.getTargetInnerEngine(ViewTarget::To);

    if (has_inner_table && !to_table_engine)
        throw Exception(ErrorCodes::INCORRECT_QUERY,
                        "You must specify where to save results of a MaterializedView query: "
                        "either ENGINE or an existing table in a TO clause");

    /// The `TO` table enforces its own constraints, indices and projections, so the ones of the view would be ignored.
    if (!has_inner_table && query.columns_list && !isReplayedTableDefinition(mode, query, local_context))
    {
        auto check_absent = [&](const ASTExpressionList * list, std::string_view clause)
        {
            if (list && !list->children.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "{} is not supported in the column list of a materialized view with TO, define it in the table {}",
                    clause, to_table_id.getNameForLogs());
        };
        check_absent(query.columns_list->constraints, "CONSTRAINT");
        check_absent(query.columns_list->indices, "INDEX");
        check_absent(query.columns_list->projections, "PROJECTION");
    }

    if (to_table_engine && to_table_engine->primary_key)
        storage_metadata.primary_key = KeyDescription::getKeyFromAST(to_table_engine->primary_key->ptr(),
                                                                     storage_metadata.columns,
                                                                     {},
                                                                     local_context->getGlobalContext());
    /// Use the database where the materialized view is created to resolve nested views
    ContextMutablePtr mv_db_context = Context::createCopy(local_context);
    mv_db_context->setCurrentDatabase(table_id_.database_name);

    auto select = SelectQueryDescription::getSelectQueryFromASTForMatView(query.select->clone(), query.refresh_strategy != nullptr, mv_db_context);
    if (isFreshDefinition(mode) && !query.refresh_strategy && selectReadsView(table_id_, select.select_query, mv_db_context))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Materialized view {} cannot select from itself", table_id_.getFullTableName());
    if (isFreshDefinition(mode) && !query.refresh_strategy && selectReadsStream(*select.select_query))
        throw Exception(ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW, "STREAM is not supported in the query of a materialized view that is filled by inserts");
    if (select.select_table_id)
    {
        auto select_table_dependent_views = DatabaseCatalog::instance().getDependentViews(select.select_table_id);

        auto max_materialized_views_count_for_table = getContext()->getServerSettings()[ServerSetting::max_materialized_views_count_for_table];
        if (max_materialized_views_count_for_table && select_table_dependent_views.size() >= max_materialized_views_count_for_table)
            throw Exception(ErrorCodes::TOO_MANY_MATERIALIZED_VIEWS,
                            "Too many materialized views, maximum: {}", max_materialized_views_count_for_table.value);
    }

    const bool is_fresh_definition = isFreshDefinition(mode);
    if (query.refresh_strategy && query.refresh_strategy->isIncremental() && is_fresh_definition)
    {
        /// A replacement builds a fresh cursor, so the next refresh would replay the source and duplicate rows.
        if (query.create_or_replace || query.replace_view)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "CREATE OR REPLACE and REPLACE are not supported for incremental refreshable materialized views");
        validateIncrementalDefinition(select.select_query, mv_db_context);
    }

    storage_metadata.setSelectQuery(select);
    if (!comment.empty())
        storage_metadata.setComment(comment);
    if (query.refresh_strategy)
        storage_metadata.setRefresh(query.refresh_strategy->clone());

    setInMemoryMetadata(storage_metadata);

    bool point_to_itself_by_uuid = has_inner_table && to_inner_uuid != UUIDHelpers::Nil
                                                   && to_inner_uuid == table_id_.uuid;
    bool point_to_itself_by_name = !has_inner_table && to_table_id.database_name == table_id_.database_name
                                                    && to_table_id.table_name == table_id_.table_name;
    if (point_to_itself_by_uuid || point_to_itself_by_name)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Materialized view {} cannot point to itself", table_id_.getFullTableName());

    auto db_engine = DatabaseCatalog::instance().getDatabase(table_id_.database_name)->getEngineName();
    bool is_replicated_db = db_engine == "Replicated";

    if (query.refresh_strategy)
    {
        fixed_uuid = query.refresh_strategy->isAppend();

        /// The temporary view of a CREATE OR REPLACE shares the target with the view being replaced.
        /// Start its refresh paused so it cannot touch the target before the rename commits.
        const bool is_create_or_replace_temp = (query.create_or_replace || query.replace_view)
            && TemporaryReplaceTableName::fromString(table_id_.table_name).has_value();

        /// Decide whether to enable coordination.
        if (is_replicated_db)
        {
            if (fixed_uuid)
            {
                /// In APPEND mode, both coordinated and uncoordinated mode make sense, so allow choosing it with a setting.
                RefreshSettings s;
                if (query.refresh_strategy->settings)
                    s.applyChanges(query.refresh_strategy->settings->changes);
                refresh_coordinated = !s[RefreshSetting::all_replicas];
            }
            else
            {
                /// In non-APPEND mode, uncoordinated refresh would just break. Require coordination.
                refresh_coordinated = true;
            }
        }

        if (is_fresh_definition && !fixed_uuid)
        {
            /// Sanity-check the table engine.
            String inner_engine;
            if (has_inner_table)
            {
                auto * storage = query.getTargetInnerEngine(ViewTarget::To);
                if (storage && storage->engine)
                    inner_engine = storage->engine->name;
            }
            else
            {
                /// The replacement temp's target ownership is checked in doCreateOrReplaceTable, so
                /// skip the guard here for it (a plain CREATE still goes through this check).
                if (!is_create_or_replace_temp)
                    if (auto task = getContext()->getRefreshSet().tryGetTaskForInnerTable(to_table_id))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table {} is already a target of another refreshable materialized view: {}", to_table_id.getFullTableName(), task->getInfo().view_id.getFullTableName());

                StoragePtr inner_table = DatabaseCatalog::instance().tryGetTable(to_table_id, getContext());
                if (inner_table)
                    inner_engine = inner_table->getName();
            }
            if (!inner_engine.empty())
            {
                bool is_replicated_table = inner_engine.starts_with("Replicated") || inner_engine.starts_with("Shared");
                if (is_replicated_table && !is_replicated_db)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "This combination doesn't work: refreshable materialized view, no APPEND, non-replicated database, replicated table. Each refresh would replace the replicated table locally, but other replicas wouldn't see it. Refusing to create");
                if (!is_replicated_table && refresh_coordinated)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "This combination doesn't work: refreshable materialized view, no APPEND, replicated database, non-replicated table. The refresh would be done on one replica, but the table would be replaced on other replicas too (with empty tables). Refusing to create");
                /// Combination (!is_replicated_table && refresh_coordinated && fixed_uuid) is also questionable:
                /// each refresh would append to a table on one arbitrarily chosen replica. But in principle it can be useful,
                /// e.g. if SELECTs are done using clusterAllReplicas(). (For the two disallowed cases above, clusterAllReplicas() wouldn't work reliably.)
            }

            /// Sanity-check permissions. This is just for usability, the main checks are done by the
            /// actual CREATE/INSERT/SELECT/EXCHANGE/DROP interpreters during refresh.
            String inner_db_name = has_inner_table ? table_id_.database_name : to_table_id.database_name;

            /// When restoring from backup, the definer user may not be backed up, which will cause the whole backup to be broken.
            /// To fix this, we don't check the permissions for the target table for the first time.
            /// If the table is created later when adding a new replica to Replicated database,
            /// we may also not have the definer, so don't check the permissions to avoid the database becoming stuck.
            if (!is_restore_from_backup)
            {
                auto refresh_context = storage_metadata.getSQLSecurityOverriddenContext(getContext());
                refresh_context->checkAccess(AccessType::DROP_TABLE | AccessType::CREATE_TABLE | AccessType::SELECT | AccessType::INSERT, inner_db_name);
            }
        }

        SettingsChanges refresh_settings_overrides;
#if CLICKHOUSE_CLOUD
        /// The overrides of this replica's group, which the Shared Catalog passes for the tables it builds.
        if (const auto & intentions = local_context->getIntentionsSharedCatalog())
            if (const auto * overrides = intentions->getReplicaGroupSettings(table_id_.uuid))
                refresh_settings_overrides = *overrides;
#endif

        refresher = RefreshTask::create(this, getContext(), *query.refresh_strategy, std::move(refresh_settings_overrides), expectsExistingState(mode), refresh_coordinated, query.is_create_empty, is_create_or_replace_temp, is_restore_from_backup);
    }

    if (!fixed_uuid)
    {
        if (expectsExistingState(mode) && !isFreshDefinition(mode))
        {
            /// Old versions of ClickHouse (when refreshable MV was experimental) could add useless
            /// UUIDs to attach queries. A definition written now is checked as for `CREATE`.
            to_table_id.uuid = UUIDHelpers::Nil;
            to_inner_uuid = UUIDHelpers::Nil;
        }
        else
        {
            if (to_inner_uuid != UUIDHelpers::Nil)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "TO INNER UUID is not allowed for materialized views with REFRESH without APPEND");
            if (to_table_id.hasUUID())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "explicit UUID is not allowed for target table of materialized view with REFRESH without APPEND");
        }
    }

    if (!has_inner_table)
    {
        target_table_id = to_table_id;
    }
    else if (expectsExistingState(mode))
    {
        /// If there is an ATTACH request, then the internal table must already be created.
        target_table_id = StorageID(getStorageID().database_name, generateInnerTableName(getStorageID()), to_inner_uuid);
    }
    else
    {
        const String & engine = to_table_engine->engine->name;
        const auto & storage_features = StorageFactory::instance().getStorageFeatures(engine);

        /// We will create a query to create an internal table.
        auto create_context = Context::createCopy(local_context);
        auto manual_create_query = make_intrusive<ASTCreateQuery>();
        String db_name = getStorageID().database_name;
        String inner_name = generateInnerTableName(getStorageID());
        manual_create_query->setDatabase(db_name);
        manual_create_query->setTable(inner_name);
        manual_create_query->uuid = to_inner_uuid;
        manual_create_query->has_uuid = to_inner_uuid != UUIDHelpers::Nil;

        auto new_columns_list = make_intrusive<ASTColumns>();
        new_columns_list->set(new_columns_list->columns, query.columns_list->columns->ptr());
        if (query.columns_list->codec_declarations)
            new_columns_list->set(new_columns_list->codec_declarations, query.columns_list->codec_declarations->ptr());
        if (query.columns_list->constraints)
            new_columns_list->set(new_columns_list->constraints, query.columns_list->constraints->ptr());
        /// A new definition passes indices and projections to every engine, so `StorageFactory` rejects them where unsupported.
        /// A replayed one (a replica of a `Replicated` database) drops them as older servers did, so it cannot fail there.
        const bool is_replayed_definition = isReplayedTableDefinition(mode, query, local_context);
        if (query.columns_list->indices && (storage_features.supports_skipping_indices || !is_replayed_definition))
            new_columns_list->set(new_columns_list->indices, query.columns_list->indices->ptr());
        if (storage_features.supports_skipping_indices)
        {
            if (query.columns_list->primary_key)
                new_columns_list->set(new_columns_list->primary_key, query.columns_list->primary_key->ptr());
            if (query.columns_list->primary_key_from_columns)
                new_columns_list->set(new_columns_list->primary_key_from_columns, query.columns_list->primary_key_from_columns->ptr());
        }
        if (query.columns_list->projections && (storage_features.supports_projections || !is_replayed_definition))
            new_columns_list->set(new_columns_list->projections, query.columns_list->projections->ptr());

        manual_create_query->set(manual_create_query->columns_list, new_columns_list);

        if (to_table_engine)
        {
            manual_create_query->set(manual_create_query->storage, to_table_engine);
            /// We need to set this flag for consistency with the parser.
            if (to_table_engine->engine && (to_table_engine->engine->name == "TimeSeries"))
                manual_create_query->is_time_series_table = true;
        }

        InterpreterCreateQuery create_interpreter(manual_create_query, create_context);
        create_interpreter.setInternal(true);
        /// The inner table comes from the backup too, so it must not get a definition other than the backup's.
        /// An inner `TimeSeries` table is an exception: the view stores only the `ENGINE = TimeSeries` clause,
        /// without the definitions of the inner tables of the `TimeSeries` table, which `normalizeTimeSeriesDefinition`
        /// generates only for a new table. They are not in the backup, so they must be generated again.
        create_interpreter.setIsRestoreFromBackup(is_restore_from_backup && !manual_create_query->is_time_series_table);
        create_interpreter.execute();

        if (fixed_uuid)
            target_table_id = DatabaseCatalog::instance().getTable({db_name, inner_name}, getContext())->getStorageID();
        else
            target_table_id = StorageID(db_name, inner_name);
    }
}

QueryProcessingStage::Enum StorageMaterializedView::getQueryProcessingStage(
    ContextPtr local_context,
    QueryProcessingStage::Enum to_stage,
    const StorageSnapshotPtr &,
    SelectQueryInfo & query_info) const
{
    const auto target_metadata = getTargetTable()->getInMemoryMetadataPtr(local_context, false);
    return getTargetTable()->getQueryProcessingStage(local_context, to_stage, getTargetTable()->getStorageSnapshot(target_metadata, local_context), query_info);
}

StorageMetadataHandle StorageMaterializedView::getInMemoryMetadataPtr(ContextPtr query_context, bool bypass_metadata_cache) const
{
    auto base_metadata = IStorage::getInMemoryMetadataPtr(query_context, bypass_metadata_cache);

    auto target = tryGetTargetTable();
    if (!target)
        return base_metadata;

    /// Override _table and _database to be materialized at the Plan level
    /// by StorageWithCommonVirtualColumns, not by the target storage's reader.
    VirtualColumnsDescription virtuals_desc;
    auto target_metadata = target->getInMemoryMetadataPtr(query_context, bypass_metadata_cache);
    for (auto desc : target_metadata->virtuals)
    {
        if (desc.name == "_table" || desc.name == "_database")
            desc.place = VirtualsMaterializationPlace::Plan;

        virtuals_desc.add(std::move(desc));
    }

    return std::make_shared<StorageInMemoryMetadata>(base_metadata->withVirtuals(std::move(virtuals_desc)));
}

void StorageMaterializedView::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    const size_t max_block_size,
    const size_t num_streams)
{
    auto view_metadata = getInMemoryMetadataPtr(local_context, false);
    auto context = view_metadata->getSQLSecurityOverriddenContext(local_context);
    /// The target read is a part of the outer plan, whose fallback decision reads the outer query's record.
    context->shareDistributedPlanLocalObject(*local_context);

    StoragePtr storage;
    TableLockHolder lock;

    if (fixed_uuid)
    {
        storage = getTargetTable();
        lock = storage->lockForShare(context->getCurrentQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);
    }
    else
    {
        std::tie(storage, lock) = refresher->getAndLockTargetTable(getTargetTableId(), context);
    }

    /// For datalake target tables (e.g. IcebergLocal), we must refresh external metadata
    /// before reading. Without this call the storage snapshot will lack the
    /// datalake_table_state, causing a LOGICAL_ERROR in iterate().
    /// Normally updateExternalDynamicMetadataIfExists is called by the analyzer/interpreter
    /// on the outermost storage, but for materialized views that is the view itself
    /// (which is a no-op), not the target table.
    storage->updateExternalDynamicMetadataIfExists(context);

    auto target_metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
    auto target_storage_snapshot = storage->getStorageSnapshot(target_metadata_snapshot, context);

    /// Reading a view column requires `SELECT` on the source-table column with the same name. A subcolumn
    /// read (e.g. `t.a`) must require exactly what reading its parent `t` requires, so normalize against the
    /// view's own schema (the one the names were resolved against), not the target table's, which can diverge.
    const auto & select_table_id = view_metadata->select.select_table_id;
    if (!select_table_id.empty())
        context->checkAccess(
            AccessType::SELECT, select_table_id, storage_snapshot->getColumnNamesForSelectAccessCheck(column_names, context, select_table_id));

    auto storage_id = storage->getStorageID();

    /// TODO: remove sql_security_type check after we turn `ignore_empty_sql_security_in_create_view_query=false`
    /// We don't need to check access if the inner table was created automatically.
    /// Subcolumns (e.g. `t.a`) are covered by the grant on their parent column, so map them back to top-level storage
    /// columns of the target table.
    if (!has_inner_table && !storage_id.empty() && view_metadata->sql_security_type)
        context->checkAccess(
            AccessType::SELECT, storage_id, target_storage_snapshot->getColumnNamesForSelectAccessCheck(column_names, context, storage_id));

    auto src_table_query_info = query_info;
    src_table_query_info.initial_storage_snapshot = storage_snapshot;

    /// `context` has a query context of its own only for a `DEFINER` / `NONE` view.
    if (local_context->hasQueryContext() && context->hasQueryContext()
        && context->getQueryContext() != local_context->getQueryContext())
    {
        auto read_query = make_intrusive<ASTSelectQuery>();
        auto select_list = make_intrusive<ASTExpressionList>();
        for (const auto & name : column_names)
            select_list->children.push_back(make_intrusive<ASTIdentifier>(name));
        read_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_list));
        read_query->replaceDatabaseAndTable(storage_id);
        local_context->getQueryContext()->addSQLSecurityOverriddenBody(getStorageID(), context, read_query);
        /// `storage->read` below bypasses the planner, which records what a read accesses.
        context->getQueryContext()->addQueryAccessInfo(storage_id, column_names);
    }

    storage->read(query_plan, column_names, target_storage_snapshot, src_table_query_info, context, processed_stage, max_block_size, num_streams);

    if (query_plan.isInitialized())
    {
        auto mv_header = *getHeaderForProcessingStage(column_names, storage_snapshot, query_info, context, processed_stage);
        auto target_header = *query_plan.getCurrentHeader();

        /// No need to convert columns that does not exist in MV
        removeNonCommonColumns(mv_header, target_header);

        /// No need to convert columns that does not exist in the result header.
        ///
        /// Distributed storage may process query up to the specific stage, and
        /// so the result header may not include all the columns from the
        /// materialized view.
        removeNonCommonColumns(target_header, mv_header);

        if (!blocksHaveEqualStructure(mv_header, target_header))
        {
            auto converting_actions = ActionsDAG::makeConvertingActions(target_header.getColumnsWithTypeAndName(),
                                                                        mv_header.getColumnsWithTypeAndName(),
                                                                        ActionsDAG::MatchColumnsMode::Name,
                                                                        context);
            /* Leave columns outside from materialized view structure as is.
             * They may be added in case of distributed query with JOIN.
             * In that case underlying table returns joined columns as well.
             */
            converting_actions.removeUnusedActions();
            auto converting_step = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(converting_actions));
            converting_step->setStepDescription("Convert target table structure to MaterializedView structure");
            query_plan.addStep(std::move(converting_step));
        }

        query_plan.addStorageHolder(storage);
        query_plan.addInterpreterContext(context);
        query_plan.addTableLock(std::move(lock));
    }
}

SinkToStoragePtr StorageMaterializedView::write(const ASTPtr & query, const StorageMetadataPtr & /*metadata_snapshot*/, ContextPtr local_context, bool async_insert)
{
    auto view_metadata = getInMemoryMetadataPtr(local_context, false);
    auto context = view_metadata->getSQLSecurityOverriddenContext(local_context);
    auto storage = getTargetTable();
    auto lock = storage->lockForShare(context->getCurrentQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);
    auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);

    auto storage_id = storage->getStorageID();

    /// TODO: remove sql_security_type check after we turn `ignore_empty_sql_security_in_create_view_query=false`
    /// We don't need to check access if the inner table was created automatically.
    if (!has_inner_table && !storage_id.empty() && view_metadata->sql_security_type)
    {
        auto query_sample_block = InterpreterInsertQuery::getSampleBlock(query->as<ASTInsertQuery &>(), storage, metadata_snapshot, context);
        context->checkAccess(AccessType::INSERT, storage_id, query_sample_block.getNames());
    }

    auto sink = storage->write(query, metadata_snapshot, context, async_insert);

    sink->addInterpreterContext(context);
    sink->addTableLock(lock);
    return sink;
}


void StorageMaterializedView::drop()
{
    auto table_id = getStorageID();

    /// The override also looks up the target table, which may be unreachable.
    const auto metadata_handle = IStorage::getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ false);
    metadata_handle->removeDefinerDependency(table_id);

    bool is_shared_catalog = false;

    if (refresher)
        refresher->drop(getContext(), is_shared_catalog);

    if (is_shared_catalog)
        return;

    /// Sync flag and the setting make sense for Atomic databases only.
    /// However, with Atomic databases, IStorage::drop() can be called only from a background task in DatabaseCatalog.
    /// Running synchronous DROP from that task leads to deadlock.
    /// Usually dropInnerTableIfAny is no-op, because the inner table is dropped before enqueueing a drop task for the MV itself.
    /// But there's a race condition with SYSTEM RESTART REPLICA: the inner table might be detached due to RESTART.
    /// In this case, dropInnerTableIfAny will not find the inner table and will not drop it during executions of DROP query for the MV itself.
    /// DDLGuard does not protect from that, because RESTART REPLICA acquires DDLGuard for the inner table name,
    /// but DROP acquires DDLGuard for the name of MV. And we cannot acquire second DDLGuard for the inner name in DROP,
    /// because it may lead to lock-order-inversion (DDLGuards must be acquired in lexicographical order).
    dropInnerTableIfAny(/* sync */ false, getContext());
}

void StorageMaterializedView::dropInnerTableIfAny(bool sync, ContextPtr local_context)
{
    if (!has_inner_table)
        return;

    std::vector<StorageID> to_drop = {getTargetTableId()};
    if (auto scratch_table_id = getRefreshScratchTableID())
        to_drop.push_back(*scratch_table_id);

    for (const StorageID & inner_table_id : to_drop)
    {
        /// We will use `sync` argument when this function is called from a DROP query
        /// and will ignore database_atomic_wait_for_drop_and_detach_synchronously when it's called from drop task.
        /// See the comment in StorageMaterializedView::drop.
        ///
        /// DDL queries with StorageMaterializedView are fundamentally broken: we can't lock DDLGuard
        /// here because DDLGuards must be locked in order of increasing table name (to avoid deadlocks),
        /// while the inner table name is almost always less than the MV name.
        /// So we just don't lock it. It's mostly ok because DatabaseReplicatedDDLWorker doesn't
        /// execute queries concurrently, but presumably there are other race conditions
        /// (I'm not the author of this code and don't know for sure, just commenting).
        /// (Why not reverse DDLGuard locking order everywhere? Because in another place we lock
        /// DDLGuard for table "<name><suffix>" while holding DDLGuard for table "<name>".)
        auto inner_table = DatabaseCatalog::instance().tryGetTable(inner_table_id, getContext());
        if (!inner_table)
            continue;

        /// Do not hold the table while it is being dropped.
        inner_table.reset();
        InterpreterDropQuery::executeDropQuery(ASTDropQuery::Kind::Drop, local_context, inner_table_id,
                                               sync, /* ignore_sync_setting */ true, /*need_ddl_guard*/ false);
    }
}

std::optional<StorageID> StorageMaterializedView::getRefreshScratchTableID() const
{
    if (!has_inner_table || fixed_uuid)
        return {};

    auto target_id = getTargetTableId();
    return StorageID(target_id.getDatabaseName(), ".tmp" + target_id.getTableName());
}

void StorageMaterializedView::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr local_context, TableExclusiveLockHolder &)
{
    if (has_inner_table)
        InterpreterDropQuery::executeDropQuery(ASTDropQuery::Kind::Truncate, local_context, getTargetTableId(), true);
}

void StorageMaterializedView::checkTableSizeBelowDropLimit(ContextPtr query_context) const
{
    /// `MATERIALIZED VIEW ... TO <existing_table>` keeps no on-disk data of its own;
    /// the implicit drop will not touch the user-owned target.
    if (!has_inner_table)
        return;

    /// Mirror `dropInnerTableIfAny`: it builds `to_drop` from `getTargetTableId()` and,
    /// when `!fixed_uuid` (refreshable / non-append), additionally from the `.tmp` inner
    /// table name. We must size-check every table that the implicit drop could delete,
    /// otherwise the zeroed `max_table_size_to_drop` context would silently bypass the
    /// guard for a non-empty `.tmp.inner...` produced by a previous refresh.
    std::vector<StorageID> to_check = {getTargetTableId()};
    if (auto scratch_table_id = getRefreshScratchTableID())
        to_check.push_back(*scratch_table_id);

    for (const StorageID & inner_id : to_check)
    {
        /// On a race (e.g. `SYSTEM RESTART REPLICA` detached the inner table),
        /// `dropInnerTableIfAny` is a no-op too, so we mirror its tolerance.
        if (auto inner = DatabaseCatalog::instance().tryGetTable(inner_id, getContext()))
            inner->checkTableSizeBelowDropLimit(query_context);
    }
}

void StorageMaterializedView::checkStatementCanBeForwarded() const
{
    if (!has_inner_table)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "MATERIALIZED VIEW targets existing table {}. "
            "Execute the statement directly on it.", getTargetTableId().getNameForLogs());
}

bool StorageMaterializedView::optimize(
    const ASTPtr & query,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & deduplicate_by_columns,
    bool cleanup,
    ContextPtr local_context)
{
    checkStatementCanBeForwarded();
    if (deduplicate)
    {
        /// Reading the view requires `SELECT` on its source table too, see `readImpl`.
        auto view_metadata = getInMemoryMetadataPtr(local_context, false);
        const auto & select_table_id = view_metadata->select.select_table_id;
        if (!select_table_id.empty())
        {
            const auto & columns = view_metadata->getColumns();
            auto context = view_metadata->getSQLSecurityOverriddenContext(local_context);
            context->checkAccess(
                AccessType::SELECT,
                select_table_id,
                columns.getColumnNamesForSelectAccessCheck(
                    deduplicate_by_columns.empty() ? columns.getNamesOfPhysical() : deduplicate_by_columns, context, select_table_id));
        }
    }
    auto storage_ptr = getTargetTable();
    auto metadata_snapshot = storage_ptr->getInMemoryMetadataPtr(local_context, false);
    return storage_ptr->optimize(query, metadata_snapshot, partition, final, deduplicate, deduplicate_by_columns, cleanup, local_context);
}

ContextMutablePtr StorageMaterializedView::createRefreshContext(const String & log_comment) const
{
    ContextPtr table_context = getContext();
    ClientInfo client_info = table_context->getClientInfo();
    auto view_metadata = getInMemoryMetadataPtr(getContext(), false);
    auto refresh_context = view_metadata->getSQLSecurityOverriddenContext(table_context, &client_info);
    /// The view query is stored SQL: read table names in it as written.
    refresh_context->setAllowCompoundTableIdentifierQualification(false);
    if (refresh_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        refresh_context->setSetting("enable_case_insensitive_syntax", false);
    /// For `SQL SECURITY DEFINER`, `getSQLSecurityOverriddenContext` fills the empty user names in
    /// the context's `ClientInfo` with the definer. Do not assign the local `client_info` copy to
    /// the context: `setClientInfo` replaces the whole struct and would wipe that identity out.
    /// Re-read it instead, so that a view without SQL security (which gets a plain copy) also gets
    /// these fields.
    {
        ClientInfo refresh_client_info = refresh_context->getClientInfo();
        refresh_client_info.interface = ClientInfo::Interface::BACKGROUND;
        refresh_client_info.client_name = "refreshable materialized view";
        /// A refresh does not go through `executeQuery`, which sets this flag for other internal queries.
        refresh_client_info.is_internal = true;
        refresh_context->setClientInfo(refresh_client_info);
    }
    refresh_context->setSetting("database_replicated_allow_replicated_engine_arguments", 3);
    refresh_context->setSetting("log_comment", log_comment);
    refresh_context->setQueryKind(ClientInfo::QueryKind::INITIAL_QUERY);
    /// The client info is inherited from the table's (global) context and has no client version.
    refresh_context->setInitiatorVersionIfUnset();
    /// Generate a random query id.
    refresh_context->setCurrentQueryId("");
    /// Use the database where the materialized view is created to run the select query in the refresh task
    refresh_context->setCurrentDatabase(getStorageID().database_name);
    return refresh_context;
}

std::tuple<boost::intrusive_ptr<ASTInsertQuery>, QueryScope>
StorageMaterializedView::prepareRefresh(RefreshMode mode, ContextMutablePtr refresh_context, std::optional<StorageID> & out_temp_table_id,
    const CursorTreeNodePtr & stream_cursor) const
{
    const bool append = mode != RefreshMode::Replace;
    const bool incremental = mode == RefreshMode::AppendIncremental;

    auto inner_table_id = getTargetTableId();
    StorageID target_table = inner_table_id;

    auto view_metadata = getInMemoryMetadataPtr(refresh_context, false);
    auto select_query = view_metadata->getSelectQuery().select_query->clone();
    InterpreterSetQuery::applySettingsFromQuery(select_query, refresh_context);

    if (incremental)
    {
        validateIncrementalDefinition(select_query, refresh_context);

        injectIncrementalStreamModifier(select_query, stream_cursor);

        /// Re-assert after applySettingsFromQuery so a view's own SETTINGS cannot disable what the STREAM source needs.
        refresh_context->setSetting("enable_streaming_queries", Field(UInt64{1}));
        refresh_context->setSetting("enable_parallel_replicas", Field(UInt64{0}));
        refresh_context->setSetting("parallel_replicas_for_non_replicated_merge_tree", Field(UInt64{0}));
        refresh_context->setSetting("allow_insert_into_iceberg", Field(UInt64{1}));
        refresh_context->setSetting("iceberg_insert_snapshot_interval_minutes", Field(Float64{0}));
    }

    if (!append)
    {
       auto query_scope = QueryScope::create(refresh_context);

        auto db = DatabaseCatalog::instance().getDatabase(inner_table_id.database_name);
        String db_name = db->getDatabaseName();
        auto new_table_name = ".tmp" + generateInnerTableName(getStorageID());

        /// Pre-check the permissions. Would be awkward if we create a temporary table and can't drop it.
        refresh_context->checkAccess(AccessType::DROP_TABLE | AccessType::CREATE_TABLE | AccessType::SELECT | AccessType::INSERT, db_name);

#if CLICKHOUSE_CLOUD
        /// The `ON LOCAL GROUP` overrides of the target are not in its create query. Taken before it, so that the
        /// definition is not older than them: every definition change is checked against the overrides.
        std::unordered_map<String, String> target_group_settings;
        if (db->getEngineName() == "Shared")
            target_group_settings = SharedDatabaseCatalog::instance().getReplicaGroupSettingsForAllGroups(
                DatabaseCatalog::instance().getTable(inner_table_id, refresh_context)->getStorageID().uuid);
#endif

        auto create_query
            = boost::dynamic_pointer_cast<ASTCreateQuery>(db->getCreateTableQuery(inner_table_id.table_name, getContext())->clone());
        create_query->setTable(new_table_name);
        create_query->setDatabase(db_name);
        create_query->create_or_replace = true;
        create_query->replace_table = true;
        /// Use UUID to ensure that the INSERT below inserts into the exact table we created, even if another replica replaced it.
        create_query->uuid = UUIDHelpers::generateV4();
        create_query->has_uuid = true;
        if (create_query->targets)
            create_query->targets->resetInnerUUIDs();

        /// Bypass the dropped-table size limits so CREATE OR REPLACE can drop a large leftover temp
        /// table from a previous failed refresh instead of leaking it as `_tmp_replace_*` (issue #104900).
        /// Set the settings on refresh_context itself rather than on a copy: createCopy does not preserve
        /// the refresh DDL metadata (parent table UUID, DDL cancellation, enqueue checks) that
        /// RefreshTask set on refresh_context, and DatabaseReplicated needs it to skip stale temp-table
        /// entries. doCreateOrReplaceTable's internal drop inherits these settings via the create context.
        refresh_context->setSetting("max_table_size_to_drop", Field(UInt64{0}));
        refresh_context->setSetting("max_partition_size_to_drop", Field(UInt64{0}));
        /// Repeats the stored definition of the target, so it is not checked as a new one.
        refresh_context->setSetting("allow_reserved_column_names", Field(UInt64{1}));
        refresh_context->setSetting("allow_default_expressions_that_always_fail", Field(UInt64{1}));
        refresh_context->setSetting("allow_nondeterministic_engine_arguments", Field(UInt64{1}));

        /// Its codecs were checked when the target was created. The settings that allow codecs also gate the query of the
        /// view, so they are changed only for the CREATE.
        Strings codec_setting_names = CompressionCodecFactory::instance().getGateSettingNames();
        codec_setting_names.emplace_back("allow_suspicious_codecs");
        SettingsChanges query_codec_settings;
        for (const auto & name : codec_setting_names)
        {
            query_codec_settings.emplace_back(name, refresh_context->getSettingsRef().get(name));
            refresh_context->setSetting(name, Field(UInt64{1}));
        }

        InterpreterCreateQuery create_interpreter(create_query, refresh_context);
        create_interpreter.setInternal(true);
        /// Notice that we discard the BlockIO that execute() returns. This means that in case of DatabaseReplicated we don't wait
        /// for other replicas to execute the query, only the current replica. Same in exchangeTargetTable() and dropTempTable().
        create_interpreter.execute();

        for (const auto & change : query_codec_settings)
            refresh_context->setSetting(change.name, change.value);

        target_table = StorageID(db_name, new_table_name, create_query->uuid);
        out_temp_table_id = target_table;

#if CLICKHOUSE_CLOUD
        /// Before the data is written, so that it is written with the overrides.
        if (!target_group_settings.empty())
            SharedDatabaseCatalog::instance().setReplicaGroupSettingsForAllGroups(
                DatabaseCatalog::instance().getTable(target_table, refresh_context), target_group_settings, refresh_context);
#endif
    }

    // Create a thread group for the query.
    auto query_scope = QueryScope::create(refresh_context);

    auto insert_query = make_intrusive<ASTInsertQuery>();
    insert_query->select = select_query;
    insert_query->setTable(target_table.table_name);
    insert_query->setDatabase(target_table.database_name);
    insert_query->table_id = target_table;

    SharedHeader header = InterpreterSelectQueryAnalyzer::getSampleBlock(insert_query->select, refresh_context);

    auto columns = make_intrusive<ASTExpressionList>(',');
    for (const String & name : header->getNames())
        columns->children.push_back(make_intrusive<ASTIdentifier>(name));
    insert_query->columns = std::move(columns);

    return {std::move(insert_query), std::move(query_scope)};
}

std::optional<StorageID> StorageMaterializedView::exchangeTargetTable(StorageID fresh_table, ContextPtr refresh_context) const
{
    /// Known problem: if the target table was ALTERed during refresh, this will effectively revert
    /// the ALTER.

    auto stale_table_id = getTargetTableId();
    fresh_table.uuid = UUIDHelpers::Nil;

    auto db = DatabaseCatalog::instance().getDatabase(stale_table_id.database_name);
    auto target_db = DatabaseCatalog::instance().getDatabase(fresh_table.database_name);
    bool exchange = DatabaseCatalog::instance().isTableExist(stale_table_id, refresh_context);

    auto query_scope = QueryScope::create(refresh_context);

    auto rename_query = make_intrusive<ASTRenameQuery>();
    rename_query->exchange = exchange;
    rename_query->addElement(fresh_table.database_name, fresh_table.table_name, stale_table_id.database_name, stale_table_id.table_name);

    InterpreterRenameQuery interpreter(rename_query, refresh_context);
    /// The check of the row policies of a rename is about the user who renames: a user for whom a row policy restricts
    /// the rows of a table must not get the table under a name without the policy. A refresh gives no table to the user:
    /// the fresh table gets the name of the target table, with the row policies of this name, and the stale table gets
    /// the name of the temporary table of the refresh only to be dropped (see `dropTempTable`). The temporary table is
    /// not under the row policies of the target table at any time, with this check or without it.
    interpreter.setSkipRowPolicyCheck(true);
    interpreter.execute();

    return exchange ? std::make_optional(fresh_table) : std::nullopt;
}

void StorageMaterializedView::dropTempTable(const StorageID & table_id, ContextMutablePtr refresh_context, String & out_exception)
{
    /// Don't apply dropped table size limits to tables produced by refreshable materialized views.
    /// Set the settings on refresh_context itself rather than on a copy: createCopy does not preserve
    /// the refresh DDL metadata (parent table UUID, DDL cancellation, enqueue checks) that RefreshTask
    /// set on refresh_context, and DatabaseReplicated needs it to skip stale temp-table entries.
    refresh_context->setSetting("max_table_size_to_drop", Field(UInt64{0}));
    refresh_context->setSetting("max_partition_size_to_drop", Field(UInt64{0}));
    /// Nothing waits for this table afterwards, so keep the drop below asynchronous.
    refresh_context->setSetting("database_atomic_wait_for_drop_and_detach_synchronously", false);

    auto query_scope = QueryScope::create(refresh_context);

    auto drop_query = make_intrusive<ASTDropQuery>();
    drop_query->setDatabase(table_id.database_name);
    drop_query->setTable(table_id.table_name);
    drop_query->kind = ASTDropQuery::Kind::Drop;
    drop_query->if_exists = true;
    drop_query->sync = false;

    Stopwatch stopwatch;
    try
    {
        InterpreterDropQuery drop_interpreter(drop_query, refresh_context);
        drop_interpreter.setInternal(true);
        drop_interpreter.execute();
    }
    catch (...)
    {
        auto query_for_logging = drop_query->formatForLogging(refresh_context->getSettingsRef()[Setting::log_queries_cut_to_length]);
        UInt64 normalized_query_hash = normalizedQueryHash(query_for_logging, false);
        logExceptionBeforeStart(query_for_logging, normalized_query_hash, refresh_context, drop_query, nullptr, stopwatch.elapsedMilliseconds(), /*internal*/ true, /*log_as_internal*/ true);
        LOG_ERROR(getLogger("StorageMaterializedView"),
            "{}: Failed to drop temporary table after refresh. Table {} is left behind and requires manual cleanup.",
            getStorageID().getFullTableName(), table_id.getFullTableName());
        out_exception = getCurrentExceptionMessage(true);
    }
}

void StorageMaterializedView::alter(
    const AlterCommands & params,
    ContextPtr local_context,
    AlterLockHolder &,
    DDLGuardPtr &)
{
    auto table_id = getStorageID();
    auto view_metadata = getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata new_metadata = *view_metadata;

    /// Use the database where the materialized view is created to resolve nested views
    ContextMutablePtr mv_db_context = Context::createCopy(local_context);
    mv_db_context->setCurrentDatabase(table_id.database_name);

    params.apply(new_metadata, mv_db_context);

    const auto & new_select = new_metadata.select;
    bool modifies_query = std::ranges::any_of(params, [](const AlterCommand & command) { return command.type == AlterCommand::MODIFY_QUERY; });
    /// A refreshable view is not triggered by inserts, so its query may read the view itself.
    if (modifies_query && !new_metadata.refresh)
    {
        if (selectReadsView(table_id, new_select.select_query, mv_db_context))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Materialized view {} cannot select from itself", table_id.getFullTableName());
        if (selectReadsStream(*new_select.select_query))
            throw Exception(ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW, "STREAM is not supported in the query of a materialized view that is filled by inserts");
    }
    new_metadata.setSelectQuery(new_select);

    /// Check the materialized view's inner table structure.
    if (has_inner_table)
    {
        auto target_table = getTargetTable();
        /// Bypass the query's metadata cache: it can hold a snapshot pinned earlier in the query,
        /// and the columns copied below have to be the inner table's current ones.
        auto target_table_metadata = target_table->getInMemoryMetadataPtr(local_context, /*bypass_metadata_cache=*/true);

        /// If this materialized view has an inner table it should always have the same columns as this materialized view.
        /// Try to find mistakes in the select query (it shouldn't have columns which are not in the inner table).
        const auto & select_query_output_columns = new_metadata.columns; /// AlterCommands::alter() analyzed the query and assigned `new_metadata.columns` before.
        checkTargetTableHasQueryOutputColumns(target_table_metadata->columns, select_query_output_columns);

        /// The inner table holds the columns this view reports, so a comment set on the view belongs
        /// there too. `isCommentAlter()` also covers the view's own table comment, and a command
        /// `prepare()` marked ignored (`IF EXISTS`, missing column) is applied to neither table.
        AlterCommands column_comment_commands = params;
        std::erase_if(column_comment_commands, [](const AlterCommand & command)
        {
            return command.ignore || !command.isCommentAlter() || command.type == AlterCommand::COMMENT_TABLE;
        });
        /// Altering the inner table is a metadata change of its own, so it has to come after every
        /// check that can still reject the statement.
        if (!column_comment_commands.empty())
        {
            auto target_alter_lock = target_table->lockForAlter(local_context->getSettingsRef()[Setting::lock_acquire_timeout]);
            /// As in InterpreterAlterQuery: the query-scoped cache can hold a snapshot pinned before
            /// this lock, and the alter below reads the inner table's metadata through that cache.
            if (auto metadata_cache = local_context->getQueryMetadataCache())
                metadata_cache->clear();
            target_table->checkAlterIsPossible(column_comment_commands, local_context);
            /// Not `local_context`: a `Replicated` database has a single ZooKeeper transaction per query
            /// and commits it at the first metadata change made from the query context itself, which has
            /// to be this view's own commit below, so both changes land in that one transaction.
            auto target_alter_context = Context::createCopy(local_context);
            /// A DDLGuard is acquired before a table's alter lock, and the alter locks of the view and
            /// of the inner table are both held here, so guarding the inner table would be a lock inversion.
            DDLGuardPtr target_ddl_guard;
            target_table->alter(column_comment_commands, target_alter_context, target_alter_lock, target_ddl_guard);
            /// Re-read, so that the copy below includes the comments just set.
            target_table_metadata = target_table->getInMemoryMetadataPtr(local_context, /*bypass_metadata_cache=*/true);
        }

        /// We need to copy the target table's columns (after checkTargetTableHasQueryOutputColumns() they can be still different - e.g. the data types of those columns can differ).
        new_metadata.columns = target_table_metadata->columns;
    }
    else
    {
        checkAllTypesAreAllowedInTable(new_metadata.getColumns().getAll());
    }

    DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, /*validate_new_create_query=*/true);

    new_metadata.updateDefinerDependency(table_id);

    setInMemoryMetadata(new_metadata);

    if (refresher)
        refresher->alterRefreshParams(new_metadata.refresh->as<const ASTRefreshStrategy &>());
}


bool StorageMaterializedView::supportsLocalGroupSettings() const
{
#if CLICKHOUSE_CLOUD
    return static_cast<bool>(refresher);
#else
    return false;
#endif
}

SettingsChanges StorageMaterializedView::prepareLocalGroupSettings(
    const SettingsChanges & current, const AlterCommands & commands, ContextPtr local_context) const
{
    /// The refresh settings are otherwise changed only by `MODIFY REFRESH`.
    local_context->checkAccess(AccessType::ALTER_VIEW_MODIFY_REFRESH, getStorageID());

    SettingsChanges overrides = current;
    commands.applySettingsCommands(overrides);

    const RefreshSettings refresh_settings;
    for (const auto & command : commands)
    {
        for (const auto & reset_setting : command.settings_resets)
        {
            if (!refresh_settings.has(reset_setting))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot reset setting '{}' because it is not a refresh setting", reset_setting);
        }
    }

    for (const auto & change : overrides)
    {
        /// Whether the replicas coordinate the refreshes is decided when the view is created.
        if (change.name == "all_replicas")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting '{}' cannot be set `ON LOCAL GROUP`", change.name);
    }

    /// Throws for an unknown setting or a value of a wrong type.
    RefreshSettings{}.applyChanges(overrides);
    return overrides;
}

void StorageMaterializedView::setLocalGroupSettings(SettingsChanges overrides, AlterLockHolder & /*alter_lock_holder*/, bool apply)
{
    refresher->setSettingsOverrides(std::move(overrides), apply);
}

void StorageMaterializedView::checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const
{
    for (const auto & command : commands)
    {
        if (command.type == AlterCommand::MODIFY_SQL_SECURITY)
        {
            if (command.sql_security->as<ASTSQLSecurity &>().type == SQLSecurityType::INVOKER)
                throw Exception(ErrorCodes::QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW, "SQL SECURITY INVOKER can't be specified for MATERIALIZED VIEW");

            continue;
        }
        if (command.isCommentAlter())
            continue;
        if (command.type == AlterCommand::MODIFY_QUERY)
        {
            const auto metadata = IStorage::getInMemoryMetadataPtr(local_context, /*bypass_metadata_cache=*/ false);
            const auto * refresh_strategy = metadata->refresh ? metadata->refresh->as<ASTRefreshStrategy>() : nullptr;
            /// The incremental cursor is keyed to the current source, so changing the query would leave it stale.
            if (refresh_strategy && refresh_strategy->isIncremental())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "MODIFY QUERY is not supported for incremental refreshable materialized views");
            continue;
        }
        if (command.type == AlterCommand::MODIFY_REFRESH && refresher)
        {
            refresher->checkAlterIsPossible(*command.refresh->as<ASTRefreshStrategy>());
            continue;
        }

        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}",
                        command.type, getName());
    }

}

void StorageMaterializedView::checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const
{
    checkStatementCanBeForwarded();
    getTargetTable()->checkMutationIsPossible(commands, settings);
}

StoragePtr StorageMaterializedView::getStorageForMutations(const ContextPtr &) const
{
    checkStatementCanBeForwarded();
    return getTargetTable();
}

Pipe StorageMaterializedView::alterPartition(
    const StorageMetadataPtr & metadata_snapshot, const PartitionCommands & commands, ContextPtr local_context)
{
    checkStatementCanBeForwarded();
    return getTargetTable()->alterPartition(metadata_snapshot, commands, local_context);
}

void StorageMaterializedView::checkAlterPartitionIsPossible(
    const PartitionCommands & commands, const StorageMetadataPtr & metadata_snapshot,
    const Settings & settings, ContextPtr local_context) const
{
    checkStatementCanBeForwarded();
    getTargetTable()->checkAlterPartitionIsPossible(commands, metadata_snapshot, settings, local_context);
}

void StorageMaterializedView::mutate(const MutationCommands & commands, ContextPtr local_context)
{
    checkStatementCanBeForwarded();
    getTargetTable()->mutate(commands, local_context);
}

void StorageMaterializedView::renameInMemory(const StorageID & new_table_id)
{
    auto old_table_id = getStorageID();
    auto inner_table_id = getTargetTableId();
    bool from_atomic_to_atomic_database = old_table_id.hasUUID() && new_table_id.hasUUID();

    if (!from_atomic_to_atomic_database && has_inner_table && tryGetTargetTable())
    {
        auto new_target_table_name = generateInnerTableName(new_table_id);

        chassert(inner_table_id.database_name == old_table_id.database_name);

        auto rename = make_intrusive<ASTRenameQuery>();
        rename->addElement(inner_table_id.database_name, inner_table_id.table_name, new_table_id.database_name, new_target_table_name);

        InterpreterRenameQuery interpreter(rename, getContext());
        interpreter.setSkipDatabaseLocks(true);
        interpreter.execute();
        updateTargetTableId(new_table_id.database_name, new_target_table_name);
    }

    IStorage::renameInMemory(new_table_id);
    if (from_atomic_to_atomic_database && has_inner_table)
    {
        chassert(inner_table_id.database_name == old_table_id.database_name);
        updateTargetTableId(new_table_id.database_name, std::nullopt);
    }

    if (refresher)
        refresher->rename(new_table_id, getTargetTableId());
}

using StorageIDSet = std::unordered_set<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual>;

/// Whether the rows written to `table` can be gone after a restart. `nullopt` if that cannot be told yet.
static std::optional<bool> keepsDataOnlyInMemory(
    StoragePtr table, bool follow_dependent_views, const ContextPtr & context, StorageIDSet & visited, DeferredTable deferred_table)
{
    bool unknown = false;
    /// `Alias` and a materialized view keep their rows in the table they point to.
    for (size_t depth = 0; table && depth < max_storage_proxy_depth; ++depth)
    {
        if (deferred_table == DeferredTable::Skip)
        {
            /// A table that is not loaded yet is not known yet.
            if (dynamic_cast<const StorageProxy *>(castStorage<IStorage>(table, DeferredTable::Skip).get()))
                return std::nullopt;
        }
        else
        {
            try
            {
                castStorage<IStorage>(table, DeferredTable::Load);
            }
            catch (...)
            {
                /// Ok: a table that cannot be loaded yet is not known yet either.
                return std::nullopt;
            }
        }
        /// A `Buffer` holds inserted rows in memory until it flushes them, even with a destination.
        if (castStorage<StorageMemory>(table, DeferredTable::Load) || castStorage<StorageBuffer>(table, DeferredTable::Load))
            return true;
        /// A `TimeSeries` table writes into target tables that need not be loaded yet when this view starts up.
        if (castStorage<StorageTimeSeries>(table, DeferredTable::Load))
            return true;
        /// An insert also writes its rows to the targets of the materialized views over the table.
        if (follow_dependent_views && visited.insert(table->getStorageID()).second)
        {
            for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(table->getStorageID()))
            {
                auto view = castStorage<StorageMaterializedView>(DatabaseCatalog::instance().tryGetTable(view_id, context), DeferredTable::Load);
                if (!view)
                    continue;
                auto res = keepsDataOnlyInMemory(view->tryGetTargetTable(), true, context, visited, deferred_table);
                if (!res)
                    unknown = true;
                else if (*res)
                    return true;
            }
        }
        /// For `Set` and `Join` this is `persistent = 0`.
        if (auto set_or_join = castStorage<StorageSetOrJoinBase>(table, DeferredTable::Load))
        {
            if (!set_or_join->hasUnreplicatedTableDataOnDisk())
                return true;
            break;
        }
        /// A `Distributed` table inserts into a local shard's table directly and resolves that table only then.
        if (auto distributed = castStorage<StorageDistributed>(table, DeferredTable::Load))
        {
            /// A cluster from cluster discovery is not known until discovery starts, which is after
            /// the tables are loaded. The answer is not known until then, and neither can a refresh
            /// insert into the table.
            ClusterPtr cluster;
            try
            {
                cluster = distributed->tryGetCluster();
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                /// Ok: a cluster that cannot be looked up is not known yet either.
            }
            if (!cluster)
                unknown = true;
            else if (cluster->getLocalShardCount() > 0)
                return true;
            break;
        }
        if (auto view = castStorage<StorageMaterializedView>(table, DeferredTable::Load))
        {
            table = view->tryGetTargetTable();
            continue;
        }
        auto underlying = table->getUnderlyingStorages();
        table = underlying.size() == 1 ? underlying.front() : nullptr;
    }
    if (unknown)
        return std::nullopt;
    return false;
}

std::optional<bool> StorageMaterializedView::refreshTargetKeepsDataOnlyInMemory(DeferredTable deferred_table) const
{
    if (!refresher)
        return false;
    /// Only an uncoordinated view persists its schedule itself. A non-APPEND refresh fills a new table
    /// and exchanges it, so the views over the target never see its rows.
    auto target = refresher->isCoordinated() ? nullptr : tryGetTargetTable();
    if (!target)
        return false;
    StorageIDSet visited;
    return keepsDataOnlyInMemory(target, refresher->isAppend(), getContext(), visited, deferred_table);
}

void StorageMaterializedView::startup()
{
    if (const auto configured_delay_ms = getContext()->getServerSettings()[ServerSetting::startup_mv_delay_ms]; configured_delay_ms)
    {
        pcg64_fast gen{randomSeed()};
        const auto delay_ms = std::uniform_int_distribution<>(0, 1)(gen) ? configured_delay_ms : 0ULL;
        if (delay_ms)
            std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
    }

    if (refresher)
        refresher->startup(refreshTargetKeepsDataOnlyInMemory(DeferredTable::Skip));
}

void StorageMaterializedView::flushAndPrepareForShutdown()
{
    if (refresher)
        refresher->shutdown();
}

void StorageMaterializedView::shutdown(bool)
{
    /// The override also looks up the target table, which may be unreachable.
    auto metadata_snapshot = IStorage::getInMemoryMetadataPtr(getContext(), /*bypass_metadata_cache=*/ false);
    const auto & select_query = metadata_snapshot->getSelectQuery();
    /// Make sure the dependency is removed after DETACH TABLE
    if (!select_query.select_table_id.empty())
        DatabaseCatalog::instance().removeViewDependency(select_query.select_table_id, getStorageID());
}

bool StorageMaterializedView::canCreateOrDropOtherTables() const
{
    return refresher && refresher->canCreateOrDropOtherTables();
}

StoragePtr StorageMaterializedView::getTargetTable() const
{
    checkStackSize();
    return DatabaseCatalog::instance().getTable(getTargetTableId(), getContext());
}

StoragePtr StorageMaterializedView::tryGetTargetTable() const
{
    checkStackSize();
    return DatabaseCatalog::instance().tryGetTable(getTargetTableId(), getContext());
}

Strings StorageMaterializedView::getDataPaths() const
{
    if (auto table = tryGetTargetTable())
        return table->getDataPaths();
    return {};
}

bool StorageMaterializedView::supportsColumnsWithDynamicStructure() const
{
    /// If target table was not created yet, we don't know if it supports dynamic subcolumns or not,
    /// but it will be checked during its future creation anyway, so we can return true here.
    auto target_table = tryGetTargetTable();
    return target_table ? target_table->supportsColumnsWithDynamicStructure() : true;
}

bool StorageMaterializedView::supportsQuantizedCodec() const
{
    auto target_table = tryGetTargetTable();
    return target_table ? target_table->supportsQuantizedCodec() : true;
}

void StorageMaterializedView::backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    /// We backup the target table's data only if it's inner.
    if (isInnerTableDataInBackup())
    {
        if (auto table = tryGetTargetTable())
            table->backupData(backup_entries_collector, data_path_in_backup, partitions);
        else
            LOG_WARNING(getLogger("StorageMaterializedView"),
                        "Inner table does not exist, will not backup any data");
    }
}

void StorageMaterializedView::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    if (isInnerTableDataInBackup())
        getTargetTable()->restoreDataFromBackup(restorer, data_path_in_backup, partitions);
}

void StorageMaterializedView::finalizeRestoreFromBackup()
{
    if (refresher)
        refresher->finalizeRestoreFromBackup();
}

bool StorageMaterializedView::supportsBackupPartition() const
{
    if (isInnerTableDataInBackup())
        return getTargetTable()->supportsBackupPartition();
    return false;
}

std::optional<UInt64> StorageMaterializedView::totalRows(ContextPtr query_context) const
{
    if (hasInnerTable())
    {
        if (auto table = tryGetTargetTable())
            return table->totalRows(query_context);
    }
    return {};
}

std::optional<UInt64> StorageMaterializedView::totalBytes(ContextPtr query_context) const
{
    if (hasInnerTable())
    {
        if (auto table = tryGetTargetTable())
            return table->totalBytes(query_context);
    }
    return {};
}

std::optional<UInt64> StorageMaterializedView::totalBytesUncompressed(const Settings & settings) const
{
    if (hasInnerTable())
    {
        if (auto table = tryGetTargetTable())
            return table->totalBytesUncompressed(settings);
    }
    return {};
}

ActionLock StorageMaterializedView::getActionLock(StorageActionBlockType type)
{
    if (type == ActionLocks::ViewRefresh && refresher)
        refresher->stop();
    /// `SYSTEM PAUSE VIEW` prevents future refreshes but does not interrupt the currently running
    /// refresh. `SYSTEM START VIEW` undoes it by clearing `stop_requested` via `onActionLockRemove`.
    else if (type == ActionLocks::ViewRefreshPause && refresher)
        refresher->pause();
    if (has_inner_table)
    {
        if (auto target_table = tryGetTargetTable())
            return target_table->getActionLock(type);
    }
    return ActionLock{};
}

bool StorageMaterializedView::isRemote() const
{
    if (auto table = tryGetTargetTable())
        return table->isRemote();
    return false;
}

bool StorageMaterializedView::readRequiresAnalyzedQuery() const
{
    if (auto table = tryGetTargetTable())
        return table->readRequiresAnalyzedQuery();
    return false;
}

void StorageMaterializedView::onActionLockRemove(StorageActionBlockType action_type)
{
    if ((action_type == ActionLocks::ViewRefresh || action_type == ActionLocks::ViewRefreshPause) && refresher)
        refresher->start();
}

void StorageMaterializedView::checkTableIsNotIncrementalRefreshSource(const StorageID & table_id, const ContextPtr & local_context, bool is_drop_database)
{
    auto & catalog = DatabaseCatalog::instance();
    for (const auto & dependent_id : catalog.getReferentialDependents(table_id))
    {
        /// `DROP DATABASE` drops dependents before their dependencies.
        if (is_drop_database && dependent_id.database_name == table_id.database_name)
            continue;
        auto view = std::dynamic_pointer_cast<StorageMaterializedView>(catalog.tryGetTable(dependent_id, local_context));
        if (!view)
            continue;
        /// The override also looks up the target table, which may be unreachable.
        auto metadata = view->IStorage::getInMemoryMetadataPtr(local_context, /*bypass_metadata_cache=*/ false);
        const auto * refresh_strategy = metadata->refresh ? metadata->refresh->as<ASTRefreshStrategy>() : nullptr;
        if (!refresh_strategy || !refresh_strategy->isIncremental())
            continue;

        auto * source_table_expr = tryGetIncrementalSourceTableExpression(metadata->getSelectQuery().select_query, /*can_throw*/ false);
        if (!source_table_expr)
            continue;
        const auto * identifier = source_table_expr->database_and_table_name->as<ASTTableIdentifier>();
        if (!identifier)
            continue;
        auto source_id = identifier->getTableId();
        if (source_id.database_name.empty())
            source_id.database_name = view->getStorageID().database_name;

        /// The cursor is in the source's block-number space, so another table under the same name would be read from a stale cursor.
        if (source_id.database_name == table_id.database_name && source_id.table_name == table_id.table_name)
            throw Exception(ErrorCodes::HAVE_DEPENDENT_OBJECTS,
                "Cannot drop, rename or exchange table {}, because it is the source of incremental refreshable materialized view {}. "
                "Drop the view first",
                table_id.getNameForLogs(), view->getStorageID().getNameForLogs());
    }
}

void StorageMaterializedView::checkDatabaseHasNoIncrementalRefreshSources(
    const IDatabase & database, const String & database_name, const ContextPtr & local_context, bool is_drop_database)
{
    /// External databases cannot hold the `MergeTree` source of an incremental view, and listing their tables may query a remote catalog.
    if (database.isExternal())
        return;

    for (auto iterator = database.getTablesIterator(local_context); iterator->isValid(); iterator->next())
        checkTableIsNotIncrementalRefreshSource(StorageID(database_name, iterator->name()), local_context, is_drop_database);

    for (auto iterator = database.getDetachedTablesIterator(local_context, {}, false); iterator->isValid(); iterator->next())
        checkTableIsNotIncrementalRefreshSource(StorageID(database_name, iterator->table()), local_context, is_drop_database);
}

StorageID StorageMaterializedView::getTargetTableId() const
{
    std::lock_guard guard(target_table_id_mutex);
    auto id = target_table_id;
    /// TODO: Avoid putting uuid into target_table_id in the first place, instead of clearing it here.
    if (!fixed_uuid)
        id.uuid = UUIDHelpers::Nil;
    return id;
}

void StorageMaterializedView::updateTargetTableId(std::optional<String> database_name, std::optional<String> table_name)
{
    std::lock_guard guard(target_table_id_mutex);
    if (database_name)
        target_table_id.database_name = *std::move(database_name);
    if (table_name)
        target_table_id.table_name = *std::move(table_name);
}

std::optional<NameSet> StorageMaterializedView::supportedPrewhereColumns() const
{
    auto table = tryGetTargetTable();
    if (!table)
        return std::nullopt;

    auto view_metadata = getInMemoryMetadataPtr(getContext(), false);
    const auto & view_columns_description = view_metadata->getColumns();
    auto target_table_metadata = table->getInMemoryMetadataPtr(getContext(), false);
    auto target_table_columns = target_table_metadata->getColumns();
    NameSet supported_columns;
    for (const auto & [name, type] : view_columns_description.getAll())
    {
        auto target_column = target_table_columns.tryGetColumn(GetColumnsOptions::All, name);
        if (!target_column || !target_column->type->equals(*type))
            continue;
        /// The filter is forwarded into the raw target read, so the column must be physical there
        /// just like here (same rule as StorageMerge): an ALIAS twin has no input it binds to.
        const auto view_kind = view_columns_description.getDefault(name).value_or(ColumnDefault{}).kind;
        const auto target_kind = target_table_columns.getDefault(name).value_or(ColumnDefault{}).kind;
        if (columnDefaultKindHasSameType(view_kind, target_kind))
            supported_columns.insert(name);
    }

    /// The loop above only compares against the target's *declared* columns. When the target
    /// aggregates other tables itself (a `Merge`, another `MaterializedView`, ...), its declared
    /// type can match while a leaf's differs, and the read delegated down to that leaf would then
    /// re-derive PREWHERE against a type the plan did not expect. Intersect with what the target
    /// itself allows so the constraint holds transitively. Target chains cannot cycle: a
    /// self-target is rejected with BAD_ARGUMENTS and a loop with INFINITE_LOOP, both at DDL time.
    if (const auto target_supported_columns = table->supportedPrewhereColumns())
        std::erase_if(supported_columns, [&](const auto & name) { return !target_supported_columns->contains(name); });

    return supported_columns;
}

bool StorageMaterializedView::supportedPrewhereColumnsIncludeSubcolumns() const
{
    if (auto table = tryGetTargetTable())
        return table->supportedPrewhereColumnsIncludeSubcolumns();
    return false;
}

void registerStorageMaterializedView(StorageFactory & factory);
void registerStorageMaterializedView(StorageFactory & factory)
{
    factory.registerStorage("MaterializedView", [](const StorageFactory::Arguments & args)
    {
        /// Pass local_context here to convey setting for inner table
        return std::make_shared<StorageMaterializedView>(
            args.table_id, args.getLocalContext(), args.query,
            args.columns, args.mode, args.comment, args.is_restore_from_backup);
    },
    SecretArgumentsSpec{},
    {.stores_no_table_data = true},
    Documentation{
        .description = "Stores the result of a `SELECT` query and keeps it up to date. "
            "When data is inserted into the source table referenced in the query, the materialized view applies the query to the new rows "
            "and stores the result in its target table. A MaterializedView is normally created with the `CREATE MATERIALIZED VIEW` statement.",
        .syntax = "CREATE MATERIALIZED VIEW name [TO target] AS SELECT ...",
        .related = {"View"}});
}

}
