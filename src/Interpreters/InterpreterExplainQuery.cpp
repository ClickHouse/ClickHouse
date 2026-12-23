#include <Core/SettingsEnums.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterExplainQuery.h>

#include <Analyzer/Utils.h>
#include <DataTypes/DataTypesNumber.h>
#include <QueryPipeline/BlockIO.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <DataTypes/DataTypeString.h>
#include <Parsers/InDepthNodeVisitor.h>
#include <Interpreters/InterpreterRunPlanQuery.h>
#include <Interpreters/PlanDocumentExporter.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/TableOverrideUtils.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Formats/FormatFactory.h>
#include <Parsers/DumpASTNode.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTRunPlanQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/ExpressionListParsers.h>
#include <Interpreters/FunctionParameterValuesVisitor.h>
#include <Parsers/FunctionSecretArgumentsFinderAST.h>
#include <Interpreters/SecretArgumentsRegistry.h>
#include <Functions/FunctionFactory.h>
#include <Parsers/parseQuery.h>

#include <Access/Common/AccessFlags.h>
#include <Access/Common/SQLSecurityDefs.h>
#include <Access/ContextAccess.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageView.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/Fragments/FragmentGraph.h>
#include <Processors/QueryPlan/Fragments/FragmentGraphExplain.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistributedPlanSets.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/ObjectFilterStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Interpreters/FunctionSecretArgumentsFinderActionsDAG.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Processors/Sinks/EmptySink.h>
#include <Processors/Sources/DelayedSource.h>
#include <Processors/Sources/RemoteSource.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/QueryPlan/Profiling/Analysis/AnalyzePlanStats.h>
#include <Processors/QueryPlan/Profiling/Analysis/PlanAnalysisSnapshot.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/Profiling/Capture/PlanWalk.h>
#include <Processors/QueryPlan/Profiling/Execution/StepProfiler.h>
#include <QueryPipeline/printPipeline.h>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/CurrentThread.h>
#include <Common/HiddenSecret.h>
#include <Common/JSONBuilder.h>
#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <Common/ThreadStatus.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ProfileEvents.h>
#include <Common/formatReadable.h>
#include <Common/maskURIPassword.h>
#include <Common/SensitiveDataMasker.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Interpreters/WhatIf/HypotheticalObjectStore.h>
#include <Storages/MergeTree/WhatIf/WhatIfEstimator.h>

#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/FunctionSecretArgumentsFinderTreeNode.h>
#include <Analyzer/TableFunctionNode.h>

#include "config.h"

#if USE_SUBSTRAIT
#include <Processors/QueryPlan/Substrait/SubstraitSerializer.h>
#endif


namespace ProfileEvents
{
    extern const Event SelectedRows;
    extern const Event SelectedBytes;
}


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_query_plan_document;
    extern const SettingsBool enable_substrait;
    extern const SettingsBool explain_syntax_single_record;
    extern const SettingsBool use_skip_indexes_on_data_read;
    extern const SettingsUInt64 query_plan_max_step_description_length;
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsExplainQueryPlanDefault explain_query_plan_default;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int INCORRECT_QUERY;
    extern const int INVALID_SETTING_VALUE;
    extern const int UNKNOWN_SETTING;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{
    /// Walk the AST and expand parameterized view "table function" calls into their inlined,
    /// parameter-substituted subqueries, so `EXPLAIN SYNTAX` and `EXPLAIN AST optimize = 1` show
    /// the resolved query. Without this expansion the query tree would show the unexpanded table
    /// function call, on either side of a JOIN.
    struct ExpandParameterizedViewsMatcher
    {
        struct Data : public WithContext
        {
            explicit Data(ContextPtr context_) : WithContext(context_) {}
        };

        static bool needChildVisit(ASTPtr &, ASTPtr &)
        {
            return true;
        }

        static void visit(ASTPtr & ast, Data & data)
        {
            if (auto * select = ast->as<ASTSelectQuery>())
                expandTables(*select, data);
        }

        /// Iterate all table expressions in the SELECT (FROM and JOINs) and expand
        /// any that are parameterized view calls.
        static void expandTables(ASTSelectQuery & select, const Data & data)
        {
            if (!select.tables() || select.tables()->children.empty())
                return;

            for (auto & child : select.tables()->children)
            {
                auto * table_element = child->as<ASTTablesInSelectQueryElement>();
                if (!table_element || !table_element->table_expression)
                    continue;

                auto * table_expr = table_element->table_expression->as<ASTTableExpression>();
                if (!table_expr || !table_expr->table_function)
                    continue;

                tryExpandTableExpression(*table_expr, data);
            }
        }

        /// If the table expression is a parameterized view call, replace it with
        /// the parameter-substituted inner query as a subquery.
        static void tryExpandTableExpression(ASTTableExpression & table_expr, const Data & data)
        {
            const auto * func = table_expr.table_function->as<ASTFunction>();
            if (!func)
                return;

            /// FINAL and SAMPLE are valid on a parameterized view at execution time, but
            /// rewriting the view call into a subquery here would attach them to the
            /// subquery, where they are rejected with `UNSUPPORTED_METHOD`. Leave the
            /// original call intact so `EXPLAIN SYNTAX` matches what execution accepts.
            if (table_expr.final || table_expr.sample_size || table_expr.sample_offset)
                return;

            auto query_context = data.getContext()->getQueryContext();

            /// A registered table function (e.g. `numbers`) takes precedence over a view with
            /// the same name, matching `QueryAnalyzer::resolveTableFunction`. Without this check
            /// a user view shadowing a built-in table function would be expanded here while
            /// regular execution would still resolve the built-in.
            if (TableFunctionFactory::instance().isTableFunctionName(func->name))
                return;

            auto is_parameterized_view = [](const StoragePtr & candidate)
            {
                const auto * view = candidate ? candidate->as<StorageView>() : nullptr;
                return view && view->isParameterizedView();
            };

            auto [database_name, table_name] = extractDatabaseAndTableNameForParameterizedView(func->name, func->isCompoundName(), query_context);
            StoragePtr storage;
            if (!table_name.empty())
                storage = DatabaseCatalog::instance().tryGetTable({database_name, table_name}, query_context);
            if (!is_parameterized_view(storage))
                return;

            auto metadata = storage->getInMemoryMetadataPtr(query_context, false);

            /// For views created with `SQL SECURITY DEFINER` or `NONE`, execution resolves the
            /// inner tables via `StorageView::getSQLSecurityOverriddenContext`. Inlining the view
            /// here would instead re-analyze the inner query under the invoker's context, so
            /// `EXPLAIN SYNTAX` would fail for users that can query the view but not its inner
            /// tables. Leave the original parameterized call intact in that case.
            if (metadata->sql_security_type && metadata->sql_security_type != SQLSecurityType::INVOKER)
                return;

            /// The inlined body is the view definition, which needs `SHOW COLUMNS` on the view, as `SHOW CREATE` does.
            const auto view_id = storage->getStorageID();
            if (!query_context->getAccess()->isGranted(AccessType::SHOW_COLUMNS, view_id.getDatabaseName(), view_id.getTableName()))
                return;

            auto view_query = metadata->getSelectQuery().inner_query->clone();
            NameToNameMap parameter_values = analyzeFunctionParamValues(table_expr.table_function, query_context);
            StorageView::replaceQueryParametersIfParameterizedView(view_query, parameter_values);

            /// Replace the table function with a subquery in-place on this table expression,
            /// rather than using `StorageView::replaceWithSubquery` which only handles the
            /// first table expression in the SELECT. Preserve the explicit alias from the
            /// original table function (e.g. `... FROM my_pv(n=1) AS t`) so identifiers in
            /// the outer query keep resolving; otherwise fall back to the view's table name
            /// so the rendered `EXPLAIN SYNTAX` keeps referring to the view.
            String alias = table_expr.table_function->tryGetAlias();
            if (alias.empty())
                alias = table_name;

            table_expr.table_function = nullptr;
            table_expr.subquery = make_intrusive<ASTSubquery>(std::move(view_query));
            table_expr.subquery->setAlias(alias);

            table_expr.children.clear();
            table_expr.children.push_back(table_expr.subquery);
        }
    };

    using ExpandParameterizedViewsVisitor = InDepthNodeVisitor<ExpandParameterizedViewsMatcher, true>;

    struct ExplainAnalyzedSyntaxMatcher
    {
        struct Data : public WithContext
        {
            Data(ContextPtr context_, bool run_passes_, Int64 passes_, bool only_analyze_)
                : WithContext(context_), run_passes(run_passes_), passes(passes_), only_analyze(only_analyze_)
            {
            }

            bool run_passes;
            Int64 passes;
            bool only_analyze;
        };

        static bool needChildVisit(ASTPtr & node, ASTPtr &)
        {
            return !node->as<ASTSelectWithUnionQuery>();
        }

        static void visit(ASTPtr & ast, Data & data)
        {
            auto * select_with_union_query = ast->as<ASTSelectWithUnionQuery>();
            if (!select_with_union_query)
                return;

            auto query_tree = buildQueryTree(ast, data.getContext());

            if (data.run_passes)
            {
                QueryTreePassManager query_tree_pass_manager(data.getContext());
                addQueryTreePasses(query_tree_pass_manager, data.only_analyze);
                size_t pass_index = data.passes < 0 ? query_tree_pass_manager.getPasses().size() : static_cast<size_t>(data.passes);
                query_tree_pass_manager.run(query_tree, pass_index);
            }

            ConvertToASTOptions ast_options;
            ast_options.use_source_expression_for_constants = true;
            auto analyzed_query = query_tree->toAST(ast_options);

            *select_with_union_query = analyzed_query->as<ASTSelectWithUnionQuery &>();
        }
    };

    using ExplainAnalyzedSyntaxVisitor = InDepthNodeVisitor<ExplainAnalyzedSyntaxMatcher, true>;

    /// Recursively hide every constant inside a secret argument, preserving the expression structure
    /// (e.g. an `encrypt` key built as `leftPad('...', 16, '*')`). Constants already masked by
    /// `resolveFunction` are left untouched so their mask ids survive; the rest are hidden here for the
    /// dump-only path where the analysis passes did not run (`run_passes = 0`).
    void maskConstantsInSubtree(QueryTreeNodePtr & node)
    {
        if (auto * constant = node->as<ConstantNode>())
        {
            if (!constant->isMasked())
                constant->setMaskId();
            return;
        }
        for (auto & child : node->getChildren())
            if (child)
                maskConstantsInSubtree(child);
    }

    class SecretArgumentsDumpVisitor : public InDepthQueryTreeVisitor<SecretArgumentsDumpVisitor>
    {
        friend class InDepthQueryTreeVisitor;
        static bool needChildVisit(VisitQueryTreeNodeType &, VisitQueryTreeNodeType &)
        {
            /// A secret-bearing function can hide under any carrier (a `UNION`, a scalar subquery, an
            /// expression list), so descend everywhere; `visitImpl` selects the ones to mask.
            return true;
        }

        void visitImpl(VisitQueryTreeNodeType & query_tree_node)
        {
            if (auto * table_function_node = query_tree_node->as<TableFunctionNode>())
            {
                auto settings_changes = table_function_node->getSettingsChanges();
                bool has_secret_settings = false;
                for (auto & change : settings_changes)
                {
                    if (renderSecretChangeValue(change))
                    {
                        change.value = String(HIDDEN_SECRET);
                        has_secret_settings = true;
                    }
                }
                if (has_secret_settings)
                    table_function_node->setSettingsChanges(std::move(settings_changes));

                auto secret_arguments = findSecretArguments(*table_function_node);
                if (!secret_arguments.hasSecrets())
                    return;

                /// A table-function secret value that is not a constant (an identifier or a constant
                /// expression, e.g. a computed url) is hidden whole: the whole argument is the
                /// credential carrier, and a tree dump cannot represent partial masking. Fail closed.
                forEachSecretArgumentNode(
                    table_function_node->getArguments().getNodes(),
                    secret_arguments,
                    [](size_t, QueryTreeNodePtr & node)
                    {
                        if (auto * constant = node->as<ConstantNode>())
                            constant->setMaskId();
                        else
                            node = std::make_shared<ConstantNode>(Field(String(HIDDEN_SECRET)));
                    });
            }
            else if (auto * function_node = query_tree_node->as<FunctionNode>())
            {
                auto secret_arguments = findSecretArguments(*function_node);
                if (!secret_arguments.hasSecrets())
                    return;

                /// An ordinary secret function (`encrypt`/`decrypt`/`HMAC`, ...) is not masked by
                /// `resolveFunction` when the dump runs with the analysis passes disabled. Its secret
                /// is carried in constants (a literal key or one built by an expression), so hide every
                /// constant inside the secret argument, keeping the structure visible.
                forEachSecretArgumentNode(
                    function_node->getArguments().getNodes(),
                    secret_arguments,
                    [](size_t, QueryTreeNodePtr & node) { maskConstantsInSubtree(node); });
            }
        }
    };

    /// Replace a node with a single `'[HIDDEN]'` literal, keeping its alias.
    void hideWholeNode(ASTPtr & node)
    {
        auto hidden = make_intrusive<ASTLiteral>(Field(String(HIDDEN_SECRET)));
        hidden->setAlias(node->tryGetAlias());
        node = std::move(hidden);
    }

    /// Replace every literal inside a node with `'[HIDDEN]'`, keeping the expression structure. Only
    /// for the secret arguments of `encrypt` / `HMAC`, where the shape is not a secret (a key built as
    /// `leftPad('...', 16, '*')` stays readable as such); every other secret slot is hidden whole.
    void hideLiteralsInSubtree(ASTPtr & node)
    {
        if (node->as<ASTLiteral>())
        {
            hideWholeNode(node);
            return;
        }
        for (auto & child : node->children)
            hideLiteralsInSubtree(child);
    }

    /// A function (not a table function or an engine) with a secret argument: `encrypt`, `HMAC`, ...
    bool isFunctionWithSecretArguments(const ASTFunction & function)
    {
        return function.getKind() == ASTFunction::Kind::ORDINARY_FUNCTION
            && FunctionFactory::instance().tryGetSecretArgumentsSpec(function.name);
    }

    bool isKeyValueArgument(const IAST & node)
    {
        const auto * function = node.as<ASTFunction>();
        return function && function->name == "equals" && function->arguments && function->arguments->children.size() == 2;
    }

    /// The secret value of a `key = value` argument is its second child; anything else carries the
    /// secret in the node itself.
    ASTPtr & secretValueSlot(ASTPtr & node)
    {
        if (isKeyValueArgument(*node))
            return node->as<ASTFunction>()->arguments->children[1];
        return node;
    }

    /// Replace an argument with the partially masked SQL the formatter prints for it: a URL with its
    /// credentials removed, or the masked locator of a `Backup` database. The original node must not
    /// stay in the tree, so text that does not parse, or parses into a node that cannot take the
    /// argument's place (a `COLUMNS(...)` matcher has no alias), hides the argument whole.
    void replaceWithMaskedText(ASTPtr & node, const String & text)
    {
        ParserExpression parser;
        const char * pos = text.data();
        String error;
        ASTPtr parsed = tryParseQuery(
            parser,
            pos,
            text.data() + text.size(),
            error,
            /* hilite= */ false,
            "masked secret argument",
            /* allow_multi_statements= */ false,
            /* max_query_size= */ 0,
            DBMS_DEFAULT_MAX_PARSER_DEPTH,
            DBMS_DEFAULT_MAX_PARSER_BACKTRACKS,
            /* skip_insignificant= */ true);
        if (!parsed || !dynamic_cast<ASTWithAlias *>(parsed.get()))
        {
            hideWholeNode(node);
            return;
        }
        parsed->setAlias(node->tryGetAlias());
        node = std::move(parsed);
    }

    /// `DumpASTNode` prints a literal through `IAST::getID`, value included, so the dump cannot hide
    /// secrets while formatting as `ASTFunction::formatImpl` does. Hide them in the tree instead. As in the
    /// formatter, a secret slot becomes one `'[HIDDEN]'` literal. That includes the slots the finder could
    /// not inspect (a url built by `concat(...)`, an identifier in a password slot): their expression is
    /// part of the secret and must not be dumped node by node. Only the `encrypt` / `HMAC` span keeps its
    /// structure (see `hideLiteralsInSubtree`). All values of a nested map (`headers(...)`,
    /// `extra_credentials(...)`) are hidden; the formatter keeps the non-secret `extra_credentials`
    /// values, so the dump is stricter.
    struct HideSecretArgumentsMatcher
    {
        struct Data
        {
        };

        static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

        static void visit(ASTPtr & ast, Data &)
        {
            auto * function = ast->as<ASTFunction>();
            if (!function || !function->arguments)
                return;

            auto secret_arguments = SecretArgumentsRegistry::instance().find(function->getKind(), FunctionAST(*function));
            if (!secret_arguments.hasSecrets())
                return;

            auto & arguments = function->arguments->children;
            for (size_t i = 0; i < arguments.size(); ++i)
            {
                if (auto * map = arguments[i]->as<ASTFunction>();
                    map && map->arguments && secret_arguments.nested_maps.contains(map->name))
                {
                    for (auto & entry : map->arguments->children)
                        hideWholeNode(secretValueSlot(entry));
                    continue;
                }

                if (auto replaced = secret_arguments.replaced_arguments.find(i); replaced != secret_arguments.replaced_arguments.end())
                {
                    replaceWithMaskedText(arguments[i], replaced->second);
                    continue;
                }

                /// An individually masked argument: only the named `key = value` form keeps its key.
                if (auto masked = secret_arguments.masked_arguments.find(i); masked != secret_arguments.masked_arguments.end())
                {
                    hideWholeNode(masked->second ? secretValueSlot(arguments[i]) : arguments[i]);
                    continue;
                }

                if (!(secret_arguments.start <= i && i < secret_arguments.start + secret_arguments.count))
                    continue;

                if (!secret_arguments.replacement.empty())
                {
                    const auto text
                        = secret_arguments.quote_replacement ? quoteString(secret_arguments.replacement) : secret_arguments.replacement;
                    replaceWithMaskedText(secret_arguments.are_named ? secretValueSlot(arguments[i]) : arguments[i], text);
                    continue;
                }

                if (secret_arguments.are_named)
                {
                    hideWholeNode(secretValueSlot(arguments[i]));
                    continue;
                }

                /// Only the span of `encrypt` / `HMAC` keeps its structure. Any other unnamed span without a
                /// replacement, such as an unreadable url in `mongodb(concat(...), 'c')`, is hidden whole. So is a
                /// `key = value` in the span: it is a positional secret written as a comparison.
                if (isFunctionWithSecretArguments(*function) && !isKeyValueArgument(*arguments[i]))
                    hideLiteralsInSubtree(arguments[i]);
                else
                    hideWholeNode(arguments[i]);
            }
        }
    };

    using HideSecretArgumentsVisitor = InDepthNodeVisitor<HideSecretArgumentsMatcher, true>;

}

BlockIO InterpreterExplainQuery::execute()
{
    BlockIO res;
    res.pipeline = executeImpl();
    return res;
}


Block InterpreterExplainQuery::getSampleBlock(const ASTExplainQuery::ExplainKind kind)
{
    if (kind == ASTExplainQuery::ExplainKind::QueryEstimates)
    {
        auto cols = NamesAndTypes{
            {"database", make_intrusive<DataTypeString>()},
            {"table", make_intrusive<DataTypeString>()},
            {"parts", make_intrusive<DataTypeUInt64>()},
            {"rows", make_intrusive<DataTypeUInt64>()},
            {"marks", make_intrusive<DataTypeUInt64>()},
        };
        return Block({
            {cols[0].type->createColumn(), cols[0].type, cols[0].name},
            {cols[1].type->createColumn(), cols[1].type, cols[1].name},
            {cols[2].type->createColumn(), cols[2].type, cols[2].name},
            {cols[3].type->createColumn(), cols[3].type, cols[3].name},
            {cols[4].type->createColumn(), cols[4].type, cols[4].name},
        });
    }

    Block res;
    ColumnWithTypeAndName col;
    col.name = "explain";
    col.type = make_intrusive<DataTypeString>();
    col.column = col.type->createColumn();
    res.insert(col);
    return res;
}

/// Split str by line feed and write as separate row to ColumnString.
static void fillColumn(IColumn & column, const std::string & str)
{
    size_t start = 0;
    size_t end = 0;
    size_t size = str.size();

    while (end < size)
    {
        if (str[end] == '\n')
        {
            column.insertData(str.data() + start, end - start);
            start = end + 1;
        }

        ++end;
    }

    if (start < end)
        column.insertData(str.data() + start, end - start);
}

/// Nothing when there is nothing to hide.
static std::optional<String> hideSecretsInExplainOutput(const String & text, const ContextPtr & context)
{
    if (canDisplaySecrets(context))
        return {};

    if (auto masker = SensitiveDataMasker::getInstance(); masker && masker->hasSensitiveData(text))
    {
        String masked = text;
        masker->wipeSensitiveData(masked);
        maskCredentialsInText(masked);
        return masked;
    }
    return maskCredentialsInText(std::string_view(text));
}

namespace
{

/// Settings. Different for each explain type.

struct QueryASTSettings
{
    bool graph = false;
    bool optimize = false;

    constexpr static char name[] = "AST";

    std::unordered_map<std::string, std::reference_wrapper<bool>> boolean_settings =
    {
        {"graph", graph},
        {"optimize", optimize}
    };

    std::unordered_map<std::string, std::reference_wrapper<Int64>> integer_settings;
};

struct QueryTreeSettings
{
    bool run_passes = true;
    bool dump_tree = true;
    bool dump_passes = false;
    bool dump_ast = false;
    Int64 passes = -1;

    /// Only for EXPLAIN SYNTAX
    bool ast_one_line = false;

    constexpr static char name[] = "QUERY TREE";

    std::unordered_map<std::string, std::reference_wrapper<bool>> boolean_settings =
    {
        {"run_passes", run_passes},
        {"dump_tree", dump_tree},
        {"dump_passes", dump_passes},
        {"dump_ast", dump_ast}
    };

    std::unordered_map<std::string, std::reference_wrapper<Int64>> integer_settings =
    {
        {"passes", passes}
    };
};

struct QueryPlanSettings
{
    ExplainPlanOptions query_plan_options;

    /// Apply query plan optimizations.
    bool optimize = true;
    bool keep_logical_steps = false;
    bool json = false;
    /// The level of the report of the Cascades choices (`cascades_choices = 1`); 0 prints the plan as usual.
    Int64 cascades_choices = 0;
    /// Prints the optimized plan as a plan document, which `RUN PLAN` takes.
    bool plan_document = false;

    constexpr static char name[] = "PLAN";

    std::unordered_map<std::string, std::reference_wrapper<bool>> boolean_settings =
    {
            {"header", query_plan_options.header},
            {"description", query_plan_options.description},
            {"actions", query_plan_options.actions},
            {"indexes", query_plan_options.indexes},
            {"indices", query_plan_options.indexes},
            {"projections", query_plan_options.projections},
            {"optimize", optimize},
            {"json", json},
            {"sorting", query_plan_options.sorting},
            {"distributed", query_plan_options.distributed},
            {"fragments", query_plan_options.fragments},
            {"tree", query_plan_options.tree},
            {"keep_logical_steps", keep_logical_steps},
            {"plan_document", plan_document},
            {"input_headers", query_plan_options.input_headers},
            {"column_structure", query_plan_options.column_structure},
            {"compact", query_plan_options.compact},
            {"pretty", query_plan_options.pretty},
            {"estimates", query_plan_options.estimates},
    };

    std::unordered_map<std::string, std::reference_wrapper<Int64>> integer_settings =
    {
            {"cascades_choices", cascades_choices},
    };
};

struct QueryPipelineSettings
{
    QueryPlan::ExplainPipelineOptions query_pipeline_options;
    bool graph = false;
    bool compact = true;

    constexpr static char name[] = "PIPELINE";

    std::unordered_map<std::string, std::reference_wrapper<bool>> boolean_settings =
    {
            {"header", query_pipeline_options.header},
            {"graph", graph},
            {"compact", compact},
            {"distributed", query_pipeline_options.distributed},
            {"compact_repeated_processor_chains", query_pipeline_options.compact_repeated_processor_chains},
    };

    std::unordered_map<std::string, std::reference_wrapper<Int64>> integer_settings;
};

struct QueryAnalyzeSettings
{
    ExplainPlanOptions query_plan_options
    {.actions = true,
    .indexes = true,
    .compact = true,
    .pretty = true,
    .time = true};

    constexpr static char name[] = "ANALYZE";

    std::unordered_map<std::string, std::reference_wrapper<bool>> boolean_settings =
    {
        {"actions", query_plan_options.actions},
        {"indexes", query_plan_options.indexes},
        {"compact", query_plan_options.compact},
        {"pretty", query_plan_options.pretty},
        {"header", query_plan_options.header},
        {"description", query_plan_options.description},
        {"projections", query_plan_options.projections},
        {"sorting", query_plan_options.sorting},
        {"input_headers", query_plan_options.input_headers},
        {"column_structure", query_plan_options.column_structure},
        {"processors", query_plan_options.processors_profile},
        {"matches", query_plan_options.matches},
        {"time", query_plan_options.time},
    };

    std::unordered_map<std::string, std::reference_wrapper<Int64>> integer_settings;
};

template <typename Settings>
struct ExplainSettings : public Settings
{
    using Settings::boolean_settings;
    using Settings::integer_settings;

    [[nodiscard]] bool has(const std::string & name_) const
    {
        return hasBooleanSetting(name_) || hasIntegerSetting(name_);
    }

    [[nodiscard]] bool hasBooleanSetting(const std::string & name_) const
    {
        return boolean_settings.count(name_) > 0;
    }

    [[nodiscard]] bool hasIntegerSetting(const std::string & name_) const
    {
        return integer_settings.count(name_) > 0;
    }

    void setBooleanSetting(const std::string & name_, bool value)
    {
        auto it = boolean_settings.find(name_);
        if (it == boolean_settings.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown setting for ExplainSettings: {}", name_);

        it->second.get() = value;
    }

    void setIntegerSetting(const std::string & name_, Int64 value)
    {
        auto it = integer_settings.find(name_);
        if (it == integer_settings.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown setting for ExplainSettings: {}", name_);

        it->second.get() = value;
    }

    [[nodiscard]] std::string getSettingsList() const
    {
        std::string res;
        for (const auto & setting : boolean_settings)
        {
            if (!res.empty())
                res += ", ";

            res += setting.first;
        }
        for (const auto & setting : integer_settings)
        {
            if (!res.empty())
                res += ", ";

            res += setting.first;
        }

        return res;
}
};

struct QuerySyntaxSettings
{
    bool oneline = false;
    bool run_query_tree_passes = false;
    bool single_record = false;
    Int64 query_tree_passes = -1;

    constexpr static char name[] = "SYNTAX";

    std::unordered_map<std::string, std::reference_wrapper<bool>> boolean_settings =
    {
        {"oneline", oneline},
        {"run_query_tree_passes", run_query_tree_passes},
        {"single_record", single_record}
    };

    std::unordered_map<std::string, std::reference_wrapper<Int64>> integer_settings =
    {
        {"query_tree_passes", query_tree_passes}
    };
};

template <typename Settings>
ExplainSettings<Settings> checkAndGetSettings(const ASTPtr & ast_settings, bool default_flag = true)
{
    ExplainSettings<Settings> settings;

    /// These lines are needed to impose the default settings for EXPLAIN PLAN
    /// We set them here instead of QueryPlanSettings, because internally
    /// we sometimes use EXPLAIN PLAN output for logging
    if constexpr (std::is_same_v<Settings, QueryPlanSettings> || std::is_same_v<Settings, QueryAnalyzeSettings>)
    {
        if (default_flag)
        {
            settings.query_plan_options.actions = true;
            settings.query_plan_options.compact = true;
            settings.query_plan_options.pretty  = true;
        }
    }
    else if constexpr (std::is_same_v<Settings, QuerySyntaxSettings>)
    {
        settings.single_record = default_flag;
    }

    if (!ast_settings)
        return settings;

    const auto & set_query = ast_settings->as<ASTSetQuery &>();

    for (const auto & change : set_query.changes)
    {
        if (!settings.has(change.name))
            throw Exception(ErrorCodes::UNKNOWN_SETTING, "Unknown setting \"{}\" for EXPLAIN {} query. "
                            "Supported settings: {}", change.name, Settings::name, settings.getSettingsList());

        if (change.value.getType() != Field::Types::UInt64)
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
                "Invalid type {} for setting \"{}\" only integer settings are supported",
                change.value.getTypeName(), change.name);

        if (settings.hasBooleanSetting(change.name))
        {
            auto value = change.value.safeGet<UInt64>();
            if (value > 1)
                throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Invalid value {} for setting \"{}\". "
                                "Expected boolean type", value, change.name);

            settings.setBooleanSetting(change.name, value);
        }
        else
        {
            auto value = change.value.safeGet<UInt64>();
            settings.setIntegerSetting(change.name, value);
        }
    }

    return settings;
}

bool explainQueryTree(
    ASTPtr explained_query,
    ContextPtr query_context,
    const QueryTreeSettings & settings,
    WriteBuffer & buf,
    bool format_ast_as_syntax)
{
    if (explained_query->as<ASTSelectWithUnionQuery>() == nullptr)
        return false;

    auto query_tree = buildQueryTree(explained_query, query_context);
    bool need_newline = false;

    if (settings.run_passes)
    {
        auto query_tree_pass_manager = QueryTreePassManager(query_context);
        addQueryTreePasses(query_tree_pass_manager);

        size_t pass_index = settings.passes < 0 ? query_tree_pass_manager.getPasses().size() : static_cast<size_t>(settings.passes);

        if (settings.dump_passes)
        {
            query_tree_pass_manager.dump(buf, pass_index);
            need_newline = true;
        }

        query_tree_pass_manager.run(query_tree, pass_index);
    }

    /// Mask secrets only after the passes: the masked tree is used solely for the dump below, so
    /// redaction (which may replace a non-constant secret value with a hidden constant) can never
    /// change how the query is analyzed. With run_passes = 0 the tree is dumped without analysis.
    if (!canDisplaySecrets(query_context))
    {
        SecretArgumentsDumpVisitor visitor;
        visitor.visit(query_tree);
    }

    if (settings.dump_tree)
    {
        if (need_newline)
            buf << "\n\n";

        query_tree->dumpTree(buf);
        need_newline = true;
    }

    if (settings.dump_ast)
    {
        if (need_newline)
            buf << "\n\n";

        IAST::FormatSettings format_settings(settings.ast_one_line);
        format_settings.show_secrets = canDisplaySecrets(query_context);

        ConvertToASTOptions ast_options;
        /// `EXPLAIN SYNTAX` shows the query in a canonical, close-to-syntax form, so constants are
        /// rendered as their source expressions and function calls are preferred over operator syntax.
        /// `EXPLAIN QUERY TREE` (dump_ast) must show the query as it actually is after the query tree passes,
        /// so neither source-expression rendering nor operator-to-function conversion is applied there.
        ast_options.use_source_expression_for_constants = format_ast_as_syntax;

        IAST::FormatState format_state;
        IAST::FormatStateStacked format_frame;
        format_frame.allow_operators = !format_ast_as_syntax;
        query_tree->toAST(ast_options)->format(buf, format_settings, format_state, format_frame);
    }

    return true;
}

/// Optimizes the plans of the sets of `IN` of a plan document, and of the sets that those plans have, with the
/// settings of the document. The importer of the document gives each set its plan, and the sets stay in the
/// optimized `plan` with their plans when the optimization of `plan` fills no set.
void optimizePlansOfDocumentSets(const QueryPlan & plan, const QueryPlanOptimizationSettings & optimization_settings)
{
    UnorderedSetWithMemoryTracking<const FutureSetFromSubquery *> optimized_sets;
    forEachSubquerySet(&plan, [&](FutureSetFromSubquery & set)
    {
        auto * plan_of_set = set.getQueryPlan();
        if (!plan_of_set || !optimized_sets.insert(&set).second)
            return false;

        auto settings_of_set = optimization_settings;
        plan_of_set->applyDistributedPlanFallbackToLocal(settings_of_set);
        plan_of_set->optimize(settings_of_set);
        return true;
    });
}

/// Copies the plans of the sets of `IN` that `plan` has, and of the sets that those plans have. The optimization of
/// a plan fills the sets that a read uses in `PREWHERE` or for an index, and a filled set does not have its plan any
/// more. So the copies are made before `plan` is optimized.
PlansOfSets copyPlansOfSets(const QueryPlan & plan)
{
    PlansOfSets copies;
    forEachSubquerySet(&plan, [&](FutureSetFromSubquery & set)
    {
        const auto * plan_of_set = set.getQueryPlan();
        const auto * state = set.getSetAndKey().get();
        if (!plan_of_set || copies.contains(state))
            return false;

        /// The copy does not have the step with the sets that the plan of the set uses: those sets get their own copies.
        copies.emplace(state, QueryPlan::cloneSubtreeForShipping(plan_of_set->getRootNode(), *plan_of_set));
        return true;
    });
    return copies;
}

/// Optimizes the copied plans as the query optimizes the plans of its sets. In a distributed plan the plan of a set
/// gets the step that removes equal rows on the workers.
void optimizeCopiedPlansOfSets(
    PlansOfSets & plans_of_sets, const QueryPlanOptimizationSettings & optimization_settings, const ContextPtr & context)
{
    for (auto & [set, plan_of_set] : plans_of_sets)
    {
        auto settings_of_set = optimization_settings;
        if (!optimization_settings.make_distributed_plan)
            plan_of_set.optimize(settings_of_set);
        else if (!optimizeSetSourceForDistributedPlan(plan_of_set, context, settings_of_set))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the set of an `IN` whose plan does not run as a distributed plan has no form in the "
                "plan document of a distributed plan");
    }
}

}

static void formatHeaderExplainAnalyze(
        UInt64 total_time_ns,
        UInt64 planning_ns,
        UInt64 execute_ns,
        const std::optional<ExecutionTimeBreakdown> & execution_breakdown,
        UInt64 read_rows,
        UInt64 read_bytes,
        Int64 peak_memory,
        WriteBuffer & out)
{
    out << "Query summary:\n";

    /// Total time, split into the planning (logical plan, optimization, physical pipeline) and execution phases.
    out << "  Time:        " << formatReadableTime(static_cast<double>(total_time_ns))
        << " (planning " << formatReadableTime(static_cast<double>(planning_ns))
        << " · execution " << formatReadableTime(static_cast<double>(execute_ns)) << ")\n";

    /// Execution time, split by what the threads were doing. The shares use the same denominator as the
    /// per-step shares, so the `in steps` share is the `branch` share of the root step.
    if (execution_breakdown)
    {
        const auto print_part = [&](std::string_view name, UInt64 part_ns)
        {
            out << name << " " << formatReadableTime(static_cast<double>(part_ns));
            if (execute_ns)
                out << fmt::format(" ({:.2f}%)", 100.0 * static_cast<double>(part_ns) / static_cast<double>(execute_ns));
        };

        out << "  Execution:   ";
        print_part("in steps", execution_breakdown->in_steps_ns);
        out << " · ";
        print_part("outside steps", execution_breakdown->outside_steps_ns);
        out << " · ";
        print_part("idle", execution_breakdown->idle_ns);
        out << "\n";
    }

    /// Rows/bytes read from tables, with throughput relative to the execution time.
    out << "  Read:        " << formatReadableQuantity(static_cast<double>(read_rows)) << " rows, "
        << formatReadableSizeWithDecimalSuffix(static_cast<double>(read_bytes));
    if (execute_ns)
    {
        const double rows_per_sec = static_cast<double>(read_rows) * 1e9 / static_cast<double>(execute_ns);
        const double bytes_per_sec = static_cast<double>(read_bytes) * 1e9 / static_cast<double>(execute_ns);
        out << " (" << formatReadableQuantity(rows_per_sec) << " rows/s., "
            << formatReadableSizeWithDecimalSuffix(bytes_per_sec) << "/s.)";
    }
    out << "\n";

    out << "  Peak memory: " << formatReadableSizeWithBinarySuffix(static_cast<double>(peak_memory)) << "\n";

    out << "\n";
}

struct InterpreterExplainQuery::AnalyzedInnerQuery
{
    QueryPlan plan;
    ContextPtr context;
    QueryPlanWithParallelReplicasBuilder parallel_replicas_builder;
    bool ignore_quota = false;
    bool ignore_limits = false;
    UInt64 planning_ns = 0;
    ExplainPlanOptions query_plan_options;
    bool time = false;
};

InterpreterExplainQuery::InterpreterExplainQuery(const ASTPtr & query_, ContextPtr context_, const SelectQueryOptions & options_)
    : WithContext(context_)
    , query(query_)
    , options(options_)
{
}

InterpreterExplainQuery::~InterpreterExplainQuery() = default;

bool InterpreterExplainQuery::isExecutableAnalyze() const
{
    const auto & ast = query->as<const ASTExplainQuery &>();
    if (ast.getKind() != ASTExplainQuery::Analyze)
        return false;

    /// Only an inner SELECT is executed by EXPLAIN ANALYZE; other inner queries are rejected in executeImpl.
    if (!dynamic_cast<const ASTSelectWithUnionQuery *>(ast.getExplainedQuery().get()))
        return false;

    /// A plan that stays distributed is rejected in executeImpl and never runs its inner SELECT, so it
    /// must not be charged as one. Planning here is not extra work: `ignoreQuota` plans the same
    /// inner query at the same moment.
    return !getAnalyzedInnerQuery().plan.staysDistributed();
}

InterpreterExplainQuery::AnalyzedInnerQuery & InterpreterExplainQuery::getAnalyzedInnerQuery() const
{
    if (analyzed_inner_query)
        return *analyzed_inner_query;

    const auto & ast = query->as<const ASTExplainQuery &>();

    /// Mirror the context and option setup that executeImpl applies before planning the inner SELECT,
    /// so the effective ignore_quota / ignore_limits we expose match what actual execution would use.
    auto inner_options = options;
    inner_options.setExplain();

    auto planning_context = Context::createCopy(getContext());
    planning_context->setIsExplain(true);
    inner_options.max_step_description_length = planning_context->getSettingsRef()[Setting::query_plan_max_step_description_length];
    InterpreterSetQuery::applySettingsFromQuery(query, planning_context);

    auto result = std::make_unique<AnalyzedInnerQuery>();

    const auto analyze_settings = checkAndGetSettings<QueryAnalyzeSettings>(ast.getSettings());
    result->query_plan_options = analyze_settings.query_plan_options;
    result->query_plan_options.mask_secrets = !canDisplaySecrets(getContext());
    result->time = analyze_settings.query_plan_options.time;

    /// Turns join statistics on for this query. It must happen before any interpreter is built: every
    /// join of the query reads the mode from the context, so joins in nested plans get it as well.
    planning_context->setJoinAnalyzeMode(
        result->query_plan_options.matches ? JoinAnalyzeMode::Exact : JoinAnalyzeMode::Derived);

    Stopwatch watch;
    {
        InterpreterSelectQueryAnalyzer interpreter(ast.getExplainedQuery(), planning_context, inner_options);
        /// A query that falls back to local execution is analyzable, and the
        /// decision must land on the interpreter context
        interpreter.applyDistributedPlanFallbackIfNeeded();
        result->context = interpreter.getContext();
        result->parallel_replicas_builder = interpreter.getQueryPlanWithParallelReplicasBuilder();
        /// Force planning so the effective ignore flags settle before we read them.
        interpreter.getQueryPlan();
        result->ignore_quota = interpreter.ignoreQuota();
        result->ignore_limits = interpreter.ignoreLimits();
        result->plan = std::move(interpreter).extractQueryPlan();
    }

    result->planning_ns = watch.elapsed();

    analyzed_inner_query = std::move(result);
    return *analyzed_inner_query;
}

bool InterpreterExplainQuery::ignoreQuota() const
{
    if (!isExecutableAnalyze())
        return IInterpreter::ignoreQuota();
    return getAnalyzedInnerQuery().ignore_quota;
}

bool InterpreterExplainQuery::ignoreLimits() const
{
    if (!isExecutableAnalyze())
        return IInterpreter::ignoreLimits();
    return getAnalyzedInnerQuery().ignore_limits;
}

QueryPipeline InterpreterExplainQuery::executeImpl()
{
    const auto & ast = query->as<const ASTExplainQuery &>();

    Block sample_block = getSampleBlock(ast.getKind());
    MutableColumns res_columns = sample_block.cloneEmptyColumns();

    WriteBufferFromOwnString buf;
    /// When set, the whole buffer is emitted as a single record. Otherwise the buffer is split
    /// on line feeds into one record per line (the default for tree-like PLAN/PIPELINE/AST output).
    bool single_record = false;
    bool insert_buf = true;

    /// The queries planned here are only described, which `StorageView::readImpl` needs to know.
    auto explain_context = Context::createCopy(getContext());
    explain_context->setIsExplain(true);
    ContextPtr query_context = explain_context;

    options.setExplain();
    options.max_step_description_length = query_context->getSettingsRef()[Setting::query_plan_max_step_description_length];

    /// https://github.com/ClickHouse/ClickHouse/issues/88467
    /// EXPLAIN is to get a good picture of how the query will execute after *static* planning.
    /// Hence disable any optimizations that stagger the planning or introduce variablility due to caches.
    auto explain_query_context = Context::createCopy(query_context);

    if (ast.getKind() != ASTExplainQuery::Analyze)
    {
        /// `EXPLAIN WHATIF` turns the setting off only for its baseline plan: the optimizer weighs a projection as the query runs
        if (ast.getKind() != ASTExplainQuery::WhatIf)
            explain_query_context->setSetting("use_skip_indexes_on_data_read", false);
        explain_query_context->setSetting("use_query_condition_cache", false);
    }

    InterpreterSetQuery::applySettingsFromQuery(query, explain_query_context);
    query_context = std::move(explain_query_context);

    switch (ast.getKind())
    {
        case ASTExplainQuery::ParsedAST:
        {
            auto settings = checkAndGetSettings<QueryASTSettings>(ast.getSettings());
            if (settings.optimize)
            {
                ExpandParameterizedViewsMatcher::Data expand_views_data(query_context);
                ExpandParameterizedViewsVisitor(expand_views_data).visit(query);

                ExplainAnalyzedSyntaxVisitor::Data data(query_context, /*run_passes=*/ true, /*passes=*/ -1, /*only_analyze=*/ false);
                ExplainAnalyzedSyntaxVisitor(data).visit(query);
            }

            /// `optimize = 1` inlines views the user may read but whose secrets they may not see.
            /// Hide them under the same gate as `SHOW CREATE`.
            if (!canDisplaySecrets(query_context))
            {
                HideSecretArgumentsVisitor::Data data;
                HideSecretArgumentsVisitor(data).visit(query);
            }

            if (settings.graph)
                dumpASTInDotFormat(*ast.getExplainedQuery(), buf);
            else
                dumpAST(*ast.getExplainedQuery(), buf);
            break;
        }
        case ASTExplainQuery::AnalyzedSyntax:
        {
            auto settings = checkAndGetSettings<QuerySyntaxSettings>(
                ast.getSettings(), query_context->getSettingsRef()[Setting::explain_syntax_single_record]);
            single_record = settings.single_record;

            /// Inline any parameterized view calls with their parameter-substituted inner queries,
            /// so EXPLAIN SYNTAX shows what the view actually expands to.
            ExpandParameterizedViewsMatcher::Data expand_views_data(query_context);
            ExpandParameterizedViewsVisitor(expand_views_data).visit(query);

            bool explain_ok = explainQueryTree(ast.getExplainedQuery(), query_context, QueryTreeSettings{
                .run_passes = settings.run_query_tree_passes,
                .dump_tree = false,
                .dump_passes = false,
                .dump_ast = true,
                .passes = settings.query_tree_passes,
                .ast_one_line = settings.oneline,
            }, buf, /*format_ast_as_syntax=*/ true);

            if (explain_ok)
                break;

            /// Not a `SELECT`: the query is shown as parsed, with every `SELECT` inside it converted through the query tree.
            ExplainAnalyzedSyntaxVisitor::Data data(query_context, settings.run_query_tree_passes, settings.query_tree_passes, /*only_analyze=*/ false);
            ExplainAnalyzedSyntaxVisitor(data).visit(query);

            IAST::FormatSettings format_settings(settings.oneline);
            format_settings.show_secrets = canDisplaySecrets(query_context);
            IAST::FormatState format_state;
            IAST::FormatStateStacked format_frame;
            format_frame.allow_operators = false;
            ast.getExplainedQuery()->format(buf, format_settings, format_state, format_frame);
            break;
        }
        case ASTExplainQuery::QueryTree:
        {
            auto settings = checkAndGetSettings<QueryTreeSettings>(ast.getSettings());
            if (!settings.dump_tree && !settings.dump_ast)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Either 'dump_tree' or 'dump_ast' must be set for EXPLAIN QUERY TREE query");

            if (!explainQueryTree(ast.getExplainedQuery(), query_context, settings, buf, /*format_ast_as_syntax=*/ false))
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Only SELECT is supported for EXPLAIN QUERY TREE query");

            break;
        }
        case ASTExplainQuery::QueryPlan:
        {
            const auto * run_plan_query = ast.getExplainedQuery()->as<ASTRunPlanQuery>();
            if (!run_plan_query && !dynamic_cast<const ASTSelectWithUnionQuery *>(ast.getExplainedQuery().get()))
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Only SELECT and RUN PLAN are supported for EXPLAIN query");

            bool pretty_version = query_context->getSettingsRef()[Setting::explain_query_plan_default] == ExplainQueryPlanDefault::PRETTY;

            auto ast_settings = ast.getSettings();

            if (ast_settings)
                for (const auto & change : ast_settings->as<ASTSetQuery &>().changes)
                {
                    if (change.name != "json" && change.name != "distributed")
                        continue;
                    if (change.value.getType() == Field::Types::UInt64 && change.value.safeGet<UInt64>() != 0)
                        pretty_version = false;
                }

            auto settings = checkAndGetSettings<QueryPlanSettings>(ast_settings, pretty_version);
            settings.query_plan_options.mask_secrets = !canDisplaySecrets(query_context);

            if (settings.query_plan_options.tree)
            {
                if (settings.query_plan_options.fragments)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Option 'tree' is not supported with option 'fragments'");
                if (settings.json)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Option 'tree' is not supported with option 'json'");
                if (settings.query_plan_options.distributed)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Option 'tree' is not supported with option 'distributed'");
                if (!settings.optimize)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option 'tree' requires option 'optimize'");
            }

            if (settings.query_plan_options.fragments)
            {
                if (settings.query_plan_options.distributed)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Option 'fragments' is not supported with option 'distributed'");
                if (!settings.optimize)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option 'fragments' requires option 'optimize'");
            }

            if (settings.plan_document)
            {
                if (!query_context->getSettingsRef()[Setting::allow_experimental_query_plan_document])
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "Option 'plan_document' is experimental. Set `allow_experimental_query_plan_document` to enable it");
                if (!settings.optimize)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option 'plan_document' requires option 'optimize'");
                if (settings.json || settings.query_plan_options.fragments || settings.query_plan_options.tree
                    || settings.query_plan_options.distributed || settings.cascades_choices > 0)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Option 'plan_document' is not supported with the options 'json', 'fragments', 'tree', 'distributed' "
                        "and 'cascades_choices'");
            }

            /// The `json = 1` document: a one-element array holding `element`, written as one record. `fragments = 1`
            /// writes its keys in camelCase, the keys of the steps too, so a reader of it sees one style.
            const auto write_json = [&](std::unique_ptr<JSONBuilder::JSONMap> element, bool camel_case_keys)
            {
                auto plan_array = std::make_unique<JSONBuilder::JSONArray>();
                plan_array->add(std::move(element));

                auto format_settings = getFormatSettings(query_context);
                format_settings.json.quote_64bit_integers = false;
                /// Unescaped, so that the masking of the output recognizes the URLs in it.
                format_settings.json.escape_forward_slashes = false;

                JSONBuilder::FormatSettings json_format_settings{.settings = format_settings, .camel_case_keys = camel_case_keys};
                JSONBuilder::FormatContext format_context{.out = buf};

                plan_array->format(json_format_settings, format_context);

                single_record = true;
            };

            QueryPlan plan;

            ContextPtr context;

            /// The plan of a plan document has its own settings of the passes: they keep the plan as the document has it.
            std::optional<QueryPlanOptimizationSettings> plan_document_optimization_settings;

            if (run_plan_query)
            {
                auto plan_document_context = Context::createCopy(query_context);
                /// With this setting, the index analysis of a read would fill the set of an `IN` during the
                /// optimization of the plan. In a distributed plan that runs the plan of the set as the optimizer
                /// chooses it, and not as the document has it.
                plan_document_context->setSetting("use_index_for_in_with_subqueries", false);
                auto document_plan = InterpreterRunPlanQuery::buildPlan(*run_plan_query, plan_document_context);
                plan = std::move(document_plan.plan);
                plan_document_optimization_settings.emplace(std::move(document_plan.optimization_settings));
                if (settings.optimize)
                    plan.applyDistributedPlanFallbackToLocal(*plan_document_optimization_settings);
                context = plan_document_context;
            }
            else
            {
                ContextPtr planning_context = query_context;
                if (settings.plan_document)
                {
                    auto document_context = Context::createCopy(query_context);
                    disablePlanningWithoutPlanDocumentForm(document_context);
                    planning_context = document_context;
                }
                InterpreterSelectQueryAnalyzer interpreter(ast.getExplainedQuery(), planning_context, options);
                /// Decide the distributed-to-local fallback the same way execution does, so the
                /// explained plan and the interpreter context match a real run. Skipped without
                /// `optimize`: the raw plan is shown and no distributed decision is ever made.
                if (settings.optimize)
                    interpreter.applyDistributedPlanFallbackIfNeeded();
                context = interpreter.getContext();
                plan = std::move(interpreter).extractQueryPlan();
            }

            if (settings.optimize)
            {
                auto optimization_settings = plan_document_optimization_settings
                    ? std::move(*plan_document_optimization_settings)
                    : QueryPlanOptimizationSettings(context);
                /// A plan document has the join as the optimizer chose it, before it becomes the steps of one algorithm.
                optimization_settings.keep_logical_steps = settings.keep_logical_steps || settings.plan_document;
                PlansOfSets plans_of_sets;
                if (settings.plan_document)
                {
                    /// A plan document has the plan of each set on its own, and not as steps of the plan.
                    optimization_settings.build_sets = false;
                    if (run_plan_query)
                    {
                        /// The sets of a document keep their plans when no read fills a set for its `PREWHERE`. The
                        /// document that comes out does not say which conditions of a read are in `PREWHERE`.
                        optimization_settings.optimize_prewhere = false;
                        optimization_settings.optimize_prewhere_after_pushdown = false;
                    }
                    else
                    {
                        plans_of_sets = copyPlansOfSets(plan);
                    }
                }
                optimization_settings.is_explain = true;
                optimization_settings.use_skip_indexes_on_data_read_at_execution = getContext()->getSettingsRef()[Setting::use_skip_indexes_on_data_read];
                optimization_settings.max_step_description_length = query_context->getSettingsRef()[Setting::query_plan_max_step_description_length];
                if (settings.cascades_choices > 0)
                {
                    optimization_settings.cascades_choices_level = settings.cascades_choices;
                    optimization_settings.cascades_choices_report = std::make_shared<QueryPlanOptimizationSettings::CascadesChoicesReport>();
                }
                plan.optimize(optimization_settings);

                if (settings.cascades_choices > 0)
                {
                    if (optimization_settings.cascades_choices_report->text.empty())
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Option 'cascades_choices' needs a plan of the Cascades optimizer "
                            "(make_distributed_plan = 1, enable_cascades_optimizer = 1)");
                    buf << optimization_settings.cascades_choices_report->text;
                    break;
                }

                /// The plans of the sets of a plan document are checked against the optimizer as the plan is.
                if (run_plan_query)
                    optimizePlansOfDocumentSets(plan, optimization_settings);

                if (settings.plan_document)
                {
                    optimizeCopiedPlansOfSets(plans_of_sets, optimization_settings, context);
                    const auto document = exportPlanDocument(plan, plans_of_sets, canDisplaySecrets(query_context)).toJSON();
                    /// The server runs a plan document as it is, so a document with a hidden value would be another plan.
                    const auto masked = hideSecretsInExplainOutput(document, query_context);
                    if (masked && *masked != document)
                        throw Exception(
                            ErrorCodes::ACCESS_DENIED,
                            "EXPLAIN plan_document cannot return this plan because it holds a value that the server hides, "
                            "like credentials in a URL. Enable `format_display_secrets_in_show_and_select` to get it");
                    buf << document;
                    break;
                }

                if (settings.query_plan_options.fragments || settings.query_plan_options.tree)
                {
                    const size_t max_step_description_length = query_context->getSettingsRef()[Setting::query_plan_max_step_description_length];
                    const auto build_explain = [&](const FragmentGraph & graph)
                    {
                        if (settings.json)
                            write_json(explainAsFragmentsJSON(graph, settings.query_plan_options), /*camel_case_keys=*/ true);
                        else if (settings.query_plan_options.tree)
                            explainAsTree(graph, buf, settings.query_plan_options, max_step_description_length);
                        else
                            explainAsFragments(graph, buf, settings.query_plan_options, max_step_description_length);
                    };
                    if (plan.staysDistributed())
                    {
                        /// The distributed_plan_cut consumes the plan since `EXPLAIN` owns this plan and discards it after printing.
                        /// `distributed_plan_cut` must outlive `graph`, whose fragments point to the plans of its stages.
                        auto distributed_plan_cut = plan.cutIntoDistributedPlan(optimization_settings);
                        auto query_plan_as_fragment_graph = buildFragmentGraph(distributed_plan_cut.distributed_plan);
                        build_explain(query_plan_as_fragment_graph);
                    }
                    else
                    {
                        std::optional<String> fallback_reason;
                        if (plan.didFallBackToLocal())
                            fallback_reason = plan.getDistributedPlanFallbackReason();
                        auto query_plan_as_fragment_graph = buildSingleFragmentGraph(plan, std::move(fallback_reason));
                        build_explain(query_plan_as_fragment_graph);
                    }
                    break;
                }
            }

            if (settings.json)
            {
                if (settings.query_plan_options.distributed)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Option 'distributed' is not supported with option 'json'");

                /// Add extra layers to make plan look more like from postgres.
                auto plan_map = std::make_unique<JSONBuilder::JSONMap>();
                plan_map->add("Plan", plan.explainPlan(settings.query_plan_options));
                write_json(std::move(plan_map), /*camel_case_keys=*/ false);
            }
            else
                plan.explainPlan(buf, settings.query_plan_options, 0, query_context->getSettingsRef()[Setting::query_plan_max_step_description_length]);
            break;
        }
        case ASTExplainQuery::QueryPipeline:
        {
            if (dynamic_cast<const ASTSelectWithUnionQuery *>(ast.getExplainedQuery().get()))
            {
                auto settings = checkAndGetSettings<QueryPipelineSettings>(ast.getSettings());
                QueryPlan plan;
                ContextPtr context;

                {
                    InterpreterSelectQueryAnalyzer interpreter(ast.getExplainedQuery(), query_context, options);
                    /// Match execution: `buildQueryPipeline` below optimizes the plan, so the
                    /// distributed-to-local fallback must be decided on the contexts first.
                    interpreter.applyDistributedPlanFallbackIfNeeded();
                    context = interpreter.getContext();
                    plan = std::move(interpreter).extractQueryPlan();
                }

                auto optimization_settings = QueryPlanOptimizationSettings(context);
                optimization_settings.is_explain = true;
                optimization_settings.use_skip_indexes_on_data_read_at_execution = getContext()->getSettingsRef()[Setting::use_skip_indexes_on_data_read];
                optimization_settings.max_step_description_length = query_context->getSettingsRef()[Setting::query_plan_max_step_description_length];
                auto pipeline = plan.buildQueryPipeline(optimization_settings, BuildQueryPipelineSettings(context));

                if (settings.graph)
                {
                    if (settings.query_pipeline_options.distributed)
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Option 'distributed' is not supported with option 'graph'");

                    /// Pipe holds QueryPlan, should not go out-of-scope
                    QueryPlanResourceHolder resources;
                    auto pipe = QueryPipelineBuilder::getPipe(std::move(*pipeline), resources);
                    const auto & processors = pipe.getProcessors();

                    if (settings.compact)
                        printPipelineCompact(processors, buf, settings.query_pipeline_options.header);
                    else
                        printPipeline(processors, buf);
                }
                else
                {
                    plan.explainPipeline(buf, settings.query_pipeline_options);
                }
            }
            else if (dynamic_cast<const ASTInsertQuery *>(ast.getExplainedQuery().get()))
            {
                auto insert_context = Context::createCopy(query_context);
                /// Mirror the factory's provenance so EXPLAIN PIPELINE plans the same route the
                /// real query would take (async INSERT ... SELECT is gated on is_initial_insert).
                const bool is_initial_insert
                    = insert_context->getClientInfo().query_kind == ClientInfo::QueryKind::INITIAL_QUERY;
                InterpreterInsertQuery insert(
                    ast.getExplainedQuery(),
                    insert_context,
                    /* allow_materialized */ false,
                    /* no_squash */ false,
                    /* no_destination */ false,
                    /* async_insert */ false,
                    is_initial_insert);
                insert.setExplainOnly(true);
                auto io = insert.execute();
                printPipeline(io.pipeline.getProcessors(), buf);
                // we do not need it anymore, it would not be executed
                io.pipeline.cancel();
            }
            else
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Only SELECT and INSERT is supported for EXPLAIN PIPELINE query");
            break;
        }
        case ASTExplainQuery::QueryEstimates:
        {
            if (!dynamic_cast<const ASTSelectWithUnionQuery *>(ast.getExplainedQuery().get()))
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Only SELECT is supported for EXPLAIN ESTIMATE query");

            auto settings = checkAndGetSettings<QueryPlanSettings>(ast.getSettings());
            QueryPlan plan;
            ContextPtr context = query_context;

            {
                InterpreterSelectQueryAnalyzer interpreter(ast.getExplainedQuery(), query_context, SelectQueryOptions());
                /// Match execution: `buildQueryPipeline` below optimizes the plan, so the
                /// distributed-to-local fallback must be decided on the contexts first.
                interpreter.applyDistributedPlanFallbackIfNeeded();
                context = interpreter.getContext();
                plan = std::move(interpreter).extractQueryPlan();
            }

            // Collect the selected marks, rows, parts during build query pipeline.
            // Hold on to the returned QueryPipelineBuilderPtr because `plan` may have pointers into
            // it (through QueryPlanResourceHolder).
            auto optimization_settings = QueryPlanOptimizationSettings(context);
            optimization_settings.use_skip_indexes_on_data_read_at_execution = getContext()->getSettingsRef()[Setting::use_skip_indexes_on_data_read];
            /// `explainEstimate` reads the counters that `ReadFromMergeTree` fills when it is built into this pipeline.
            optimization_settings.make_distributed_plan = false;
            auto builder = plan.buildQueryPipeline(optimization_settings, BuildQueryPipelineSettings(context));

            plan.explainEstimate(res_columns);
            insert_buf = false;
            break;
        }
        case ASTExplainQuery::TableOverride:
        {
            if (auto * table_function = ast.getTableFunction()->as<ASTFunction>(); !table_function || table_function->name != "mysql")
            {
                throw Exception(ErrorCodes::INCORRECT_QUERY, "EXPLAIN TABLE OVERRIDE is not supported for the {}() table function", table_function->name);
            }
            auto storage = query_context->getQueryContext()->executeTableFunction(ast.getTableFunction());
            auto metadata = storage->getInMemoryMetadataPtr(query_context, false);
            const StorageInMemoryMetadata & metadata_snapshot = *metadata;
            TableOverrideAnalyzer::Result override_info;
            TableOverrideAnalyzer override_analyzer(ast.getTableOverride());
            override_analyzer.analyze(metadata_snapshot, override_info);
            override_info.appendTo(buf);
            break;
        }
        case ASTExplainQuery::CurrentTransaction:
        {
            if (ast.getSettings())
                throw Exception(ErrorCodes::UNKNOWN_SETTING, "Settings are not supported for EXPLAIN CURRENT TRANSACTION query.");

            if (auto txn = query_context->getCurrentTransaction())
            {
                String dump = txn->dumpDescription();
                buf.write(dump.data(), dump.size());
            }
            else
            {
                writeCString("<no current transaction>", buf);
            }

            break;
        }
        case ASTExplainQuery::WhatIf:
        {
            const auto & query_ast = ast.getExplainedQuery();
            if (!dynamic_cast<const ASTSelectWithUnionQuery *>(query_ast.get()))
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Only SELECT is supported for EXPLAIN WHATIF query");

            auto whatif_result = estimateHypotheticalObjects(query_ast, query_context, ast.getSettings());
            whatif_result.format(buf);
            break;
        }
        case ASTExplainQuery::Substrait:
        {
            #if USE_SUBSTRAIT
            if (!query_context->getSettingsRef()[Setting::enable_substrait])
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "EXPLAIN SUBSTRAIT is experimental. Set `enable_substrait` to enable it");

            /// Substrait could express writes, perhaps we should support it in the future.
            if (!dynamic_cast<const ASTSelectWithUnionQuery *>(ast.getExplainedQuery().get()))
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Only SELECT is supported for EXPLAIN SUBSTRAIT query");

            if (ast.getSettings())
                throw Exception(ErrorCodes::UNKNOWN_SETTING, "Settings are not supported for EXPLAIN SUBSTRAIT query");

            QueryPlan plan;
            ContextPtr context;

            {
                auto planning_context = Context::createCopy(query_context);
                disableSubstraitIncompatiblePlanning(planning_context);
                InterpreterSelectQueryAnalyzer interpreter(ast.getExplainedQuery(), planning_context, options);
                interpreter.applyDistributedPlanFallbackIfNeeded();
                context = interpreter.getContext();
                plan = std::move(interpreter).extractQueryPlan();
            }

            auto optimization_settings = makeSubstraitCompatibleOptimizationSettings(context);
            optimization_settings.is_explain = true;
            optimization_settings.max_step_description_length = query_context->getSettingsRef()[Setting::query_plan_max_step_description_length];
            plan.optimize(optimization_settings);

            const auto json = serializeQueryPlanToSubstraitJSON(plan, context);
            if (const auto masked = hideSecretsInExplainOutput(json, query_context); masked && *masked != json)
                throw Exception(
                    ErrorCodes::ACCESS_DENIED,
                    "EXPLAIN SUBSTRAIT cannot return this plan because it holds a value that the server hides, "
                    "like credentials in a URL. Enable `format_display_secrets_in_show_and_select` to get it");
            buf.write(json.data(), json.size());
            single_record = true;
            break;
#else
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED, "EXPLAIN SUBSTRAIT requires a build with Substrait support (ENABLE_SUBSTRAIT)");
#endif
        }
        case DB::ASTExplainQuery::Analyze:
        {
            if (!dynamic_cast<const ASTSelectWithUnionQuery *>(ast.getExplainedQuery().get()))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only SELECT is currently supported for EXPLAIN ANALYZE query");

            /// Plan the inner SELECT. This is cached when ignoreQuota / ignoreLimits already triggered
            /// it during quota charging in executeQuery, so the inner query is never planned twice.
            /// getAnalyzedInnerQuery also validates the EXPLAIN ANALYZE settings (the same check that was
            /// previously done here), so invalid settings are still rejected, just without re-parsing.
            /// EXPLAIN ANALYZE executes the inner SELECT, so quota and result limits must follow the same
            /// rules as running that SELECT directly; the inner interpreter resolves the effective
            /// ignore_quota / ignore_limits during planning (e.g. `system.one` is exempt from the quota).
            auto & analyzed = getAnalyzedInnerQuery();

            /// A query that fell back to local execution is a plain local query and is analyzable.
            /// Only a plan that stays distributed is rejected: its rewrite into exchange and remote
            /// steps cannot be executed here. The decision was recorded on the plan by
            /// `getAnalyzedInnerQuery` for both analyzers.
            if (analyzed.plan.staysDistributed())
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "EXPLAIN ANALYZE doesn't support queries executed in distributed mode");

            auto outer_thread_group = CurrentThread::getGroup();
            if (!outer_thread_group)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "EXPLAIN ANALYZE: current thread is not attached to a thread group");

            /// Keep the group alive until the plan and pipeline release their operator trackers.
            auto analyze_thread_group = ThreadGroup::createForExplainAnalyze(outer_thread_group);
            analyze_thread_group->memory_tracker.setDescription("EXPLAIN ANALYZE");

            QueryPlan plan = std::move(analyzed.plan);
            ContextPtr context = analyzed.context;
            auto parallel_replicas_builder = analyzed.parallel_replicas_builder;
            const bool inner_ignore_quota = analyzed.ignore_quota;
            const bool inner_ignore_limits = analyzed.ignore_limits;
            UInt64 planning_ns = analyzed.planning_ns;
            Stopwatch watch;

            auto optimization_settings = QueryPlanOptimizationSettings(context);

            optimization_settings.max_step_description_length = query_context->getSettingsRef()[Setting::query_plan_max_step_description_length];
            optimization_settings.query_plan_with_parallel_replicas_builder = parallel_replicas_builder;

            watch.restart();
            plan.optimize(optimization_settings);
            planning_ns += watch.elapsed();

            /// Build the per-plan pretty-names registry now: buildQueryPipeline below moves the ActionsDAGs
            /// out of the plan steps, so the names must be snapshotted before the pipeline consumes the plan.
            /// EXPLAIN ANALYZE rejects distributed plans above, so this covers the whole plan tree.
            PrettyNamesPerPlan precomputed_pretty_names
                = QueryPlanFormat::buildPrettyNamesPerPlan(plan, /*only_built_child_plans=*/ false);

            plan.setConcurrencyControl(context->getSettingsRef()[Setting::use_concurrency_control]);

            QueryPipeline pipeline;
            StepProfilerPtr step_profiler;
            UInt64 execute_ns = 0;
            {
                /// Operator trackers created during pipeline construction must have the same parent as during execution.
                ThreadGroupSwitcher switcher(analyze_thread_group, ThreadName::COMPLETED_PIPELINE_EXECUTOR, /*allow_existing_group=*/true);

                watch.restart();
                auto pipeline_builder = plan.buildQueryPipeline(optimization_settings, BuildQueryPipelineSettings(context), false);
                planning_ns += watch.elapsed();

                watch.restart();
                pipeline = QueryPipelineBuilder::getPipeline(std::move(*pipeline_builder));

                pipeline.setNormalizedQueryHash(query_context->getNormalizedQueryHash());
                auto to_complete = options.to_stage == QueryProcessingStage::Complete;
                auto quota = (!inner_ignore_quota && to_complete) ? context->getQuota() : nullptr;

                /// setLimitsAndQuota attaches a transform, so it must run before the pipeline is completed below.
                if (!inner_ignore_limits && to_complete)
                {
                    auto limits = StreamLocalLimits::forQueryResult(context->getSettingsRef());
                    pipeline.setLimitsAndQuota(limits, quota);
                }

                if (quota)
                    pipeline.setQuota(quota);

                pipeline.complete(std::make_shared<EmptySink>(pipeline.getSharedHeader()));

                /// Inspect the materialized pipeline rather than the plan: remote execution always shows up as one of
                /// these sources, including when it comes from nested sub-plans the plan walk would miss.
                for (const auto & processor : pipeline.getProcessors())
                {
                    const auto * proc_ptr = processor.get();
                    if (dynamic_cast<const RemoteSource *>(proc_ptr)
                        || dynamic_cast<const RemoteTotalsSource *>(proc_ptr)
                        || dynamic_cast<const RemoteExtremesSource *>(proc_ptr)
                        || dynamic_cast<const DelayedSource *>(proc_ptr))
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "EXPLAIN ANALYZE doesn't support queries executed in distributed mode");
                }

                planning_ns += watch.elapsed();

                const PlanWalk walk = PlanWalk::of(plan, /*only_built_child_plans=*/ false);
                chassert(!walk.has_step_without_index, "a step of a query was built outside of its thread group");
                step_profiler = std::make_shared<StepProfiler>(walk, analyzed.time);
                pipeline.setStepProfiler(step_profiler);

                CompletedPipelineExecutor executor(pipeline);

                if (auto cancel_callback = getContext()->getInteractiveCancelCallback())
                    executor.setCancelCallback(
                        std::move(cancel_callback),
                        query_context->getSettingsRef()[Setting::interactive_delay] / 1000);

                watch.restart();
                executor.execute();
                execute_ns = watch.elapsed();
            }

            UInt64 total_time_ns = planning_ns + execute_ns;

            UInt64 read_rows   = analyze_thread_group->performance_counters[ProfileEvents::SelectedRows];
            UInt64 read_bytes  = analyze_thread_group->performance_counters[ProfileEvents::SelectedBytes];
            Int64  peak_memory = analyze_thread_group->memory_tracker.getPeak();

            AnalyzeStepsStats steps_to_stats(pipeline, *step_profiler, watch.getStart(), execute_ns);

            formatHeaderExplainAnalyze(
                total_time_ns, planning_ns, execute_ns, steps_to_stats.executionTimeBreakdown(), read_rows, read_bytes, peak_memory, buf);

            plan.explainPlan(buf,
            analyzed.query_plan_options,
            0,
            query_context->getSettingsRef()[Setting::query_plan_max_step_description_length],
            &precomputed_pretty_names,
            "",
            false,
            &steps_to_stats);
        }
    }
    buf.finalize();
    if (insert_buf)
    {
        /// The visitors above hide declared secrets. Credentials anywhere else, like in a URL
        /// that a plan step prints, and the text that `query_masking_rules` match are hidden
        /// like in an exception message: the configured rules first, then the built-in masking.
        const auto masked = hideSecretsInExplainOutput(buf.str(), query_context);
        const String & text = masked ? *masked : buf.str();
        if (single_record)
            res_columns[0]->insertData(text.data(), text.size());
        else
            fillColumn(*res_columns[0], text);
    }

    return QueryPipeline(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(sample_block.cloneWithColumns(std::move(res_columns)))));
}

void registerInterpreterExplainQuery(InterpreterFactory & factory);
void registerInterpreterExplainQuery(InterpreterFactory & factory)
{
    auto create_fn = [](const InterpreterFactory::Arguments & args)
    { return std::make_unique<InterpreterExplainQuery>(args.query, args.context, args.options); };
    factory.registerInterpreter("InterpreterExplainQuery", create_fn);
}

}
