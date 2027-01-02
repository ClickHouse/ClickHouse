#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterExplainQuery.h>

#include <DataTypes/DataTypesNumber.h>
#include <QueryPipeline/BlockIO.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/InDepthNodeVisitor.h>
#include <Interpreters/InterpreterSelectWithUnionQuery.h>
#include <Interpreters/InterpreterSelectQuery.h>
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
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/FunctionSecretArgumentsFinder.h>
#include <Parsers/FunctionSecretArgumentsFinderAST.h>
#include <Parsers/parseQuery.h>

#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageView.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Interpreters/FunctionSecretArgumentsFinderActionsDAG.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Storages/SelectQueryInfo.h>
#include <Processors/Sinks/EmptySink.h>
#include <Processors/Sources/DelayedSource.h>
#include <Processors/Sources/RemoteSource.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <QueryPipeline/printPipeline.h>

#include <Common/JSONBuilder.h>
#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <Common/maskURIPassword.h>
#include <Common/SensitiveDataMasker.h>
#include <Core/Defines.h>
#include <Core/Settings.h>

#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/FunctionSecretArgumentsFinderTreeNode.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_analyzer;
    extern const SettingsUInt64 query_plan_max_step_description_length;
}

namespace ErrorCodes
{
    extern const int INCORRECT_QUERY;
    extern const int INVALID_SETTING_VALUE;
    extern const int UNKNOWN_SETTING;
    extern const int LOGICAL_ERROR;
    extern const int ACCESS_DENIED;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
}

namespace
{
    /// Looks for parameterized views whose definition the user may not see: that needs `SHOW COLUMNS`, as `SHOW CREATE` does.
    struct FindHiddenParameterizedViewData : public WithContext
    {
        using TypeToVisit = const ASTTableExpression;

        explicit FindHiddenParameterizedViewData(ContextPtr context_) : WithContext(context_) {}

        bool found = false;

        void visit(const ASTTableExpression & table_expr, const ASTPtr &)
        {
            if (found)
                return;

            auto query_context = getContext()->getQueryContext();
            const auto table_id = getStorageID(table_expr, query_context);
            if (!table_id)
                return;

            auto storage = DatabaseCatalog::instance().tryGetTable(table_id, query_context);
            const auto * view = storage ? storage->as<StorageView>() : nullptr;
            if (!view || !view->isParameterizedView())
                return;

            const auto view_id = storage->getStorageID();
            found = !query_context->getAccess()->isGranted(AccessType::SHOW_COLUMNS, view_id.getDatabaseName(), view_id.getTableName());
        }

    private:
        /// `InterpreterSelectQuery` inlines a parameterized view also when it is named without a call.
        static StorageID getStorageID(const ASTTableExpression & table_expr, const ContextPtr & query_context)
        {
            if (table_expr.database_and_table_name)
            {
                const auto * identifier = table_expr.database_and_table_name->as<ASTTableIdentifier>();
                return identifier ? query_context->tryResolveStorageID(identifier->getTableId()) : StorageID::createEmpty();
            }

            const auto * func = table_expr.table_function ? table_expr.table_function->as<ASTFunction>() : nullptr;
            if (!func)
                return StorageID::createEmpty();

            /// The name is resolved as in `Context::executeTableFunction`, which `InterpreterSelectQuery` calls: there,
            /// a view takes precedence over a table function of the same name.
            if (func->isCompoundName())
            {
                std::vector<std::string> parts;
                splitInto<'.'>(parts, func->name);
                if (parts.size() == 2)
                    return {parts[0], parts[1]};
            }
            return {query_context->getCurrentDatabase(), func->name};
        }
    };

    using FindHiddenParameterizedViewVisitor = ConstInDepthNodeVisitor<ConstOneTypeMatcher<FindHiddenParameterizedViewData>, true>;

    struct ExplainAnalyzedSyntaxMatcher
    {
        struct Data : public WithContext
        {
            explicit Data(ContextPtr context_) : WithContext(context_) {}
        };

        static bool needChildVisit(ASTPtr & node, ASTPtr &)
        {
            return !node->as<ASTSelectQuery>();
        }

        static void visit(ASTPtr & ast, Data & data)
        {
            if (auto * select = ast->as<ASTSelectQuery>())
                visit(*select, ast, data);
        }

        static void visit(ASTSelectQuery & select, ASTPtr & node, Data & data)
        {
            /// `InterpreterSelectQuery` leaves the definitions of the views used in nested queries in the AST,
            /// so the check has to precede it and cover the whole query.
            FindHiddenParameterizedViewData hidden_view(data.getContext());
            FindHiddenParameterizedViewVisitor(hidden_view).visit(node);
            if (hidden_view.found)
                return;

            InterpreterSelectQuery interpreter(
                node, data.getContext(), SelectQueryOptions(QueryProcessingStage::FetchColumns).analyze().modify());

            const SelectQueryInfo & query_info = interpreter.getQueryInfo();
            if (query_info.view_query)
            {
                ASTPtr tmp;
                StorageView::replaceWithSubquery(select, query_info.view_query->clone(), tmp, query_info.is_parameterized_view);
            }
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
                auto secret_arguments = TableFunctionSecretArgumentsFinderTreeNode(*table_function_node).getResult();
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
                            node = std::make_shared<ConstantNode>(Field("[HIDDEN]"));
                    });
            }
            else if (auto * function_node = query_tree_node->as<FunctionNode>())
            {
                auto secret_arguments = FunctionSecretArgumentsFinderTreeNode(*function_node).getResult();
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
        auto hidden = make_intrusive<ASTLiteral>(Field("[HIDDEN]"));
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

    /// Keep in sync with the names `FunctionSecretArgumentsFinder` sends to `findEncryptionFunctionSecretArguments`
    /// and `findHMACSecretArguments`. A name missing here only makes the dump stricter: its span is hidden whole.
    bool isEncryptionOrHMACFunction(const ASTFunction & function)
    {
        return function.name == "encrypt" || function.name == "decrypt" || function.name == "aes_encrypt_mysql"
            || function.name == "aes_decrypt_mysql" || function.name == "tryDecrypt" || equalsCaseInsensitive(function.name, "HMAC");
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

            auto secret_arguments = FunctionSecretArgumentsFinderAST(*function).getResult();
            if (!secret_arguments.hasSecrets())
                return;

            auto & arguments = function->arguments->children;
            for (size_t i = 0; i < arguments.size(); ++i)
            {
                if (auto * map = arguments[i]->as<ASTFunction>();
                    map && map->arguments && std::ranges::contains(secret_arguments.nested_maps, map->name))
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
                if (isEncryptionOrHMACFunction(*function) && !isKeyValueArgument(*arguments[i]))
                    hideLiteralsInSubtree(arguments[i]);
                else
                    hideWholeNode(arguments[i]);
            }
        }
    };

    using HideSecretArgumentsVisitor = InDepthNodeVisitor<HideSecretArgumentsMatcher, true>;

    bool hasSecretsInActionsDAG(const ActionsDAG & dag)
    {
        for (const auto & node : dag.getNodes())
        {
            if (node.is_masked_secret)
                return true;
            if (node.type == ActionsDAG::ActionType::FUNCTION
                && FunctionSecretArgumentsFinderActionsDAG(node).getResult().hasSecrets())
                return true;
        }
        return false;
    }

    bool hasSecretsInStep(const IQueryPlanStep & step)
    {
        if (const auto * expression_step = dynamic_cast<const ExpressionStep *>(&step))
            return hasSecretsInActionsDAG(expression_step->getExpression());
        if (const auto * filter_step = dynamic_cast<const FilterStep *>(&step))
            return hasSecretsInActionsDAG(filter_step->getExpression());
        if (const auto * totals_having_step = dynamic_cast<const TotalsHavingStep *>(&step))
            return totals_having_step->getActions() && hasSecretsInActionsDAG(*totals_having_step->getActions());
        if (const auto * filling_step = dynamic_cast<const FillingStep *>(&step))
            return filling_step->getInterpolateDescription()
                && hasSecretsInActionsDAG(filling_step->getInterpolateDescription()->actions);
        if (const auto * join_step = dynamic_cast<const JoinStepLogical *>(&step))
            return hasSecretsInActionsDAG(join_step->getActionsDAG());
        if (const auto * source_step = dynamic_cast<const SourceStepWithFilterBase *>(&step))
        {
            if (source_step->getFilterActionsDAG() && hasSecretsInActionsDAG(*source_step->getFilterActionsDAG()))
                return true;
            if (const auto prewhere_info = source_step->getPrewhereInfo();
                prewhere_info && hasSecretsInActionsDAG(prewhere_info->prewhere_actions))
                return true;
            if (const auto row_level_filter = source_step->getRowLevelFilter();
                row_level_filter && hasSecretsInActionsDAG(row_level_filter->actions))
                return true;
            return false;
        }
        return false;
    }

    /// The old analyzer builds the `ActionsDAG` without masking secret constants (the node names come
    /// from `IAST::getColumnName`, which embeds literal values), so a plan dump cannot hide them.
    /// Fail closed: refuse to dump a plan that carries secrets.
    void throwIfPlanHasSecrets(const QueryPlan & plan)
    {
        if (!plan.isInitialized())
            return;

        std::vector<const QueryPlan::Node *> stack = {plan.getRootNode()};
        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();

            if (node->step)
            {
                if (hasSecretsInStep(*node->step))
                    throw Exception(ErrorCodes::ACCESS_DENIED,
                        "Not enough privileges to execute EXPLAIN of a query with an old analyzer."
                        "SET enable_analyzer = 1 or get privileges to display secrets for select queries "
                        "and set setting format_display_secrets_in_show_and_select = 1.");

                for (const auto * child_plan : node->step->getChildPlans())
                    if (child_plan && child_plan->isInitialized())
                        stack.push_back(child_plan->getRootNode());
            }

            for (const auto * child : node->children)
                stack.push_back(child);
        }
    }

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
            {"database", std::make_shared<DataTypeString>()},
            {"table", std::make_shared<DataTypeString>()},
            {"parts", std::make_shared<DataTypeUInt64>()},
            {"rows", std::make_shared<DataTypeUInt64>()},
            {"marks", std::make_shared<DataTypeUInt64>()},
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
    col.type = std::make_shared<DataTypeString>();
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
            {"keep_logical_steps", keep_logical_steps},
            {"input_headers", query_plan_options.input_headers},
            {"column_structure", query_plan_options.column_structure},
            {"compact", query_plan_options.compact},
            {"pretty", query_plan_options.pretty},

    };

    std::unordered_map<std::string, std::reference_wrapper<Int64>> integer_settings;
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
    };

    std::unordered_map<std::string, std::reference_wrapper<Int64>> integer_settings;
};

template <typename Settings>
struct ExplainSettings : public Settings
{
    using Settings::boolean_settings;
    using Settings::integer_settings;

    bool has(const std::string & name_) const
    {
        return hasBooleanSetting(name_) || hasIntegerSetting(name_);
    }

    bool hasBooleanSetting(const std::string & name_) const
    {
        return boolean_settings.count(name_) > 0;
    }

    bool hasIntegerSetting(const std::string & name_) const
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

    std::string getSettingsList() const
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
    Int64 query_tree_passes = -1;

    constexpr static char name[] = "SYNTAX";

    std::unordered_map<std::string, std::reference_wrapper<bool>> boolean_settings =
    {
        {"oneline", oneline},
        {"run_query_tree_passes", run_query_tree_passes}
    };

    std::unordered_map<std::string, std::reference_wrapper<Int64>> integer_settings =
    {
        {"query_tree_passes", query_tree_passes}
    };
};

template <typename Settings>
ExplainSettings<Settings> checkAndGetSettings(const ASTPtr & ast_settings)
{
    if (!ast_settings)
        return {};

    ExplainSettings<Settings> settings;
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
    WriteBuffer & buf)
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

        query_tree->toAST()->format(buf, format_settings);
    }

    return true;
}

}

QueryPipeline InterpreterExplainQuery::executeImpl()
{
    const auto & ast = query->as<const ASTExplainQuery &>();

    Block sample_block = getSampleBlock(ast.getKind());
    MutableColumns res_columns = sample_block.cloneEmptyColumns();

    WriteBufferFromOwnString buf;
    bool single_line = false;
    bool insert_buf = true;

    ContextPtr query_context = getContext();

    options.setExplain();
    options.max_step_description_length = query_context->getSettingsRef()[Setting::query_plan_max_step_description_length];

    /// https://github.com/ClickHouse/ClickHouse/issues/88467
    /// EXPLAIN is to get a good picture of how the query will execute after *static* planning.
    /// Hence disable any optimizations that stagger the planning or introduce variablility due to caches.
    auto explain_query_context = Context::createCopy(query_context);
    /// The queries planned here are only described, which `StorageView::read` needs to know.
    explain_query_context->setIsExplain(true);
    explain_query_context->setSetting("use_skip_indexes_on_data_read", false);
    explain_query_context->setSetting("use_query_condition_cache", false);
    InterpreterSetQuery::applySettingsFromQuery(query, explain_query_context);
    query_context = std::move(explain_query_context);

    switch (ast.getKind())
    {
        case ASTExplainQuery::ParsedAST:
        {
            auto settings = checkAndGetSettings<QueryASTSettings>(ast.getSettings());
            if (settings.optimize)
            {
                ExplainAnalyzedSyntaxVisitor::Data data(query_context);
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
            auto settings = checkAndGetSettings<QuerySyntaxSettings>(ast.getSettings());

            if (query_context->getSettingsRef()[Setting::allow_experimental_analyzer])
            {
                bool explain_ok = explainQueryTree(ast.getExplainedQuery(), query_context, QueryTreeSettings{
                    .run_passes = settings.run_query_tree_passes,
                    .dump_tree = false,
                    .dump_passes = false,
                    .dump_ast = true,
                    .passes = settings.query_tree_passes,
                    .ast_one_line = settings.oneline,
                }, buf);

                if (explain_ok)
                    break;
                auto query_context_mutable = Context::createCopy(query_context);
                query_context_mutable->setSetting("allow_experimental_analyzer", false);
                query_context = std::move(query_context_mutable);
            }

            ExplainAnalyzedSyntaxVisitor::Data data(query_context);
            ExplainAnalyzedSyntaxVisitor(data).visit(query);

            IAST::FormatSettings format_settings(settings.oneline);
            format_settings.show_secrets = canDisplaySecrets(query_context);
            ast.getExplainedQuery()->format(buf, format_settings);
            break;
        }
        case ASTExplainQuery::QueryTree:
        {
            if (!query_context->getSettingsRef()[Setting::allow_experimental_analyzer])
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "EXPLAIN QUERY TREE is only supported with the analyzer. SET enable_analyzer = 1.");

            auto settings = checkAndGetSettings<QueryTreeSettings>(ast.getSettings());
            if (!settings.dump_tree && !settings.dump_ast)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Either 'dump_tree' or 'dump_ast' must be set for EXPLAIN QUERY TREE query");

            if (!explainQueryTree(ast.getExplainedQuery(), query_context, settings, buf))
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Only SELECT is supported for EXPLAIN QUERY TREE query");

            break;
        }
        case ASTExplainQuery::QueryPlan:
        {
            if (!dynamic_cast<const ASTSelectWithUnionQuery *>(ast.getExplainedQuery().get()))
                throw Exception(ErrorCodes::INCORRECT_QUERY, "Only SELECT is supported for EXPLAIN query");

            auto settings = checkAndGetSettings<QueryPlanSettings>(ast.getSettings());
            QueryPlan plan;

            ContextPtr context;

            if (query_context->getSettingsRef()[Setting::allow_experimental_analyzer])
            {
                InterpreterSelectQueryAnalyzer interpreter(ast.getExplainedQuery(), query_context, options);
                context = interpreter.getContext();
                plan = std::move(interpreter).extractQueryPlan();
            }
            else
            {
                InterpreterSelectWithUnionQuery interpreter(ast.getExplainedQuery(), query_context, options);
                interpreter.buildQueryPlan(plan);
                context = interpreter.getContext();
            }

            if (settings.optimize)
            {
                auto optimization_settings = QueryPlanOptimizationSettings(context);
                optimization_settings.keep_logical_steps = settings.keep_logical_steps;
                optimization_settings.is_explain = true;
                optimization_settings.max_step_description_length = query_context->getSettingsRef()[Setting::query_plan_max_step_description_length];
                plan.optimize(optimization_settings);
            }

            if (!query_context->getSettingsRef()[Setting::allow_experimental_analyzer]
                && !canDisplaySecrets(query_context))
                throwIfPlanHasSecrets(plan);

            if (settings.json)
            {
                if (settings.query_plan_options.distributed)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Option 'distributed' is not supported with option 'json'");

                /// Add extra layers to make plan look more like from postgres.
                auto plan_map = std::make_unique<JSONBuilder::JSONMap>();
                plan_map->add("Plan", plan.explainPlan(settings.query_plan_options));
                auto plan_array = std::make_unique<JSONBuilder::JSONArray>();
                plan_array->add(std::move(plan_map));

                auto format_settings = getFormatSettings(query_context);
                format_settings.json.quote_64bit_integers = false;
                /// Unescaped, so that the masking of the output recognizes the URLs in it.
                format_settings.json.escape_forward_slashes = false;

                JSONBuilder::FormatSettings json_format_settings{.settings = format_settings};
                JSONBuilder::FormatContext format_context{.out = buf};

                plan_array->format(json_format_settings, format_context);

                single_line = true;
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

                if (query_context->getSettingsRef()[Setting::allow_experimental_analyzer])
                {
                    InterpreterSelectQueryAnalyzer interpreter(ast.getExplainedQuery(), query_context, options);
                    context = interpreter.getContext();
                    plan = std::move(interpreter).extractQueryPlan();
                }
                else
                {
                    InterpreterSelectWithUnionQuery interpreter(ast.getExplainedQuery(), query_context, options);
                    interpreter.buildQueryPlan(plan);
                    context = interpreter.getContext();

                    /// Without `header = 1` the pipeline dump shows no column names, so nothing can leak.
                    if (settings.query_pipeline_options.header && !canDisplaySecrets(query_context))
                        throwIfPlanHasSecrets(plan);
                }

                auto optimization_settings = QueryPlanOptimizationSettings(context);
                optimization_settings.is_explain = true;
                optimization_settings.max_step_description_length = query_context->getSettingsRef()[Setting::query_plan_max_step_description_length];
                auto pipeline = plan.buildQueryPipeline(optimization_settings, BuildQueryPipelineSettings(context));

                if (settings.graph)
                {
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
                auto insert_context = Context::createCopy(getContext());
                insert_context->setIsExplain(true);
                InterpreterInsertQuery insert(
                    ast.getExplainedQuery(),
                    insert_context,
                    /* allow_materialized */ false,
                    /* no_squash */ false,
                    /* no_destination */ false,
                    /* async_insert */ false);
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

            if (context->getSettingsRef()[Setting::allow_experimental_analyzer])
            {
                InterpreterSelectQueryAnalyzer interpreter(ast.getExplainedQuery(), query_context, SelectQueryOptions());
                context = interpreter.getContext();
                plan = std::move(interpreter).extractQueryPlan();
            }
            else
            {
                InterpreterSelectWithUnionQuery interpreter(ast.getExplainedQuery(), query_context, SelectQueryOptions());
                context = interpreter.getContext();
                interpreter.buildQueryPlan(plan);
            }

            // Collect the selected marks, rows, parts during build query pipeline.
            // Hold on to the returned QueryPipelineBuilderPtr because `plan` may have pointers into
            // it (through QueryPlanResourceHolder).
            auto builder = plan.buildQueryPipeline(QueryPlanOptimizationSettings(context), BuildQueryPipelineSettings(context));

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
            auto metadata_snapshot = storage->getInMemoryMetadata();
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
    }
    buf.finalize();
    if (insert_buf)
    {
        /// The visitors above hide declared secrets. Credentials anywhere else, like in a URL
        /// that a plan step prints, and the text that `query_masking_rules` match are hidden
        /// like in an exception message: the configured rules first, then the built-in masking.
        std::optional<String> masked;
        if (!canDisplaySecrets(query_context))
        {
            masked = buf.str();
            if (auto masker = SensitiveDataMasker::getInstance())
                masker->wipeSensitiveData(*masked);
            maskCredentialsInText(*masked);
        }
        const String & text = masked ? *masked : buf.str();
        if (single_line)
            res_columns[0]->insertData(text.data(), text.size());
        else
            fillColumn(*res_columns[0], text);
    }

    return QueryPipeline(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(sample_block.cloneWithColumns(std::move(res_columns)))));
}

void registerInterpreterExplainQuery(InterpreterFactory & factory)
{
    auto create_fn = [](const InterpreterFactory::Arguments & args)
    { return std::make_unique<InterpreterExplainQuery>(args.query, args.context, args.options); };
    factory.registerInterpreter("InterpreterExplainQuery", create_fn);
}

}
