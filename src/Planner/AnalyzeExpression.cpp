#include <Planner/AnalyzeExpression.h>

#include <Interpreters/InterpreterSelectQueryAnalyzer.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/createUniqueAliasesIfNecessary.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <base/find_symbols.h>
#include <Columns/IColumn.h>
#include <Columns/ColumnConst.h>
#include <Common/checkStackSize.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/FieldVisitorToString.h>
#include <Common/quoteString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/indexHint.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExecuteScalarSubqueriesVisitor.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTSubquery.h>
#include <Planner/CollectSets.h>
#include <Planner/CollectTableExpressionData.h>
#include <Planner/Planner.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerSteps.h>
#include <Planner/PlannerContext.h>
#include <Planner/PlannerCorrelatedSubqueries.h>
#include <Planner/Utils.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/FieldToDataType.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Storages/StorageDummy.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <algorithm>
#include <unordered_map>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_AGGREGATION;
    extern const int UNKNOWN_IDENTIFIER;
}


/// Build the analyzer DAG up to (and including) `buildSetInplace`, set-determinism
/// marking, and `indexHint` input promotion.  Output column names are NOT yet
/// rewritten to AST conventions (no projection, no aliasing, no source-column
/// appending).  This is the costly part — it runs `QueryAnalyzer::resolve` and
/// executes any `IN (subquery)` sets — and is shared by helpers that need the
/// resulting DAG in different post-processed shapes.
struct CoreAnalysisResult
{
    ActionsDAG actions;
    /// AST column names using `getColumnName()` (no aliases applied).  Length
    /// matches the original AST children before wildcard expansion.
    std::vector<String> ast_column_names_no_aliases;
    /// AST column names using `getAliasOrColumnName()`.  Length matches the
    /// original AST children before wildcard expansion.
    std::vector<String> ast_column_names_with_aliases;
    /// The `IN (subquery)` sets of the expression, left unbuilt when `build_subquery_sets` is false.
    PreparedSets::Subqueries unbuilt_subquery_sets;
};

/// Collect every name an identifier of the expression may resolve through: each dot-joined run of
/// the parts of a compound identifier, also with leading parts dropped (a `table.column` or
/// `db.table.column` qualifier). The parts are split on dots again, because an identifier built from
/// a column name (e.g. `my.json.b` for a subcolumn of the column `my.json`) may keep the dots inside a
/// single part, while the analyzer resolves it part by part. Returns false if the expression contains
/// a wildcard, a column matcher, or a parameterized identifier - those may reference columns not
/// named in the AST.
static bool collectReferencedNames(const IAST & ast, NameSet & prefixes, NameSet & full_names)
{
    checkStackSize();

    if (ast.as<ASTAsterisk>() || ast.as<ASTQualifiedAsterisk>()
        || ast.as<ASTColumnsRegexpMatcher>() || ast.as<ASTColumnsListMatcher>()
        || ast.as<ASTQualifiedColumnsRegexpMatcher>() || ast.as<ASTQualifiedColumnsListMatcher>())
        return false;

    if (const auto * identifier = ast.as<ASTIdentifier>())
    {
        if (identifier->isParam())
            return false;

        std::vector<String> parts;
        for (const auto & name_part : identifier->name_parts)
            splitInto<'.'>(parts, name_part);

        for (size_t begin = 0; begin < parts.size(); ++begin)
        {
            String name;
            for (size_t end = begin; end < parts.size(); ++end)
            {
                if (end != begin)
                    name += '.';
                name += parts[end];
                prefixes.insert(name);
            }
            full_names.insert(name);
        }
        return true;
    }

    for (const auto & child : ast.children)
        if (!collectReferencedNames(*child, prefixes, full_names))
            return false;

    return true;
}

/// Narrow `available_columns` down to the columns the expression may reference, so that the
/// synthetic table the expression is analyzed over does not have to describe every column of a
/// wide table: building its `ColumnsDescription` and resolving over it costs time proportional to
/// the number of columns and their subcolumns, and some callers compile a standalone expression for
/// every query (e.g. the partition key adjusted by `MergeTreePartition::adjustPartitionKey`).
///
/// A column is kept if it is a dot-separated prefix of an identifier (`t` for `t.a`, a subcolumn
/// reference) or an identifier is a dot-separated prefix of it (`n.a` for `n`, a `Nested` column
/// that is resolved as a whole). Returns `std::nullopt` if every column must be kept.
static std::optional<NamesAndTypesList> getReferencedColumns(const IAST & ast, const NamesAndTypesList & available_columns)
{
    NameSet prefixes;
    NameSet full_names;
    if (!collectReferencedNames(ast, prefixes, full_names))
        return std::nullopt;

    NamesAndTypesList result;
    for (const auto & column : available_columns)
    {
        bool referenced = prefixes.contains(column.name);
        for (size_t pos = column.name.find('.'); !referenced && pos != String::npos; pos = column.name.find('.', pos + 1))
            referenced = full_names.contains(column.name.substr(0, pos));

        if (referenced)
            result.push_back(column);
    }

    if (result.size() == available_columns.size())
        return std::nullopt;

    return result;
}

/// The analyzer constructs the functions of the expression with the context of the query node it
/// resolves, which is a private copy of the caller's context, destroyed when the analysis returns. A
/// function that keeps a weak reference to its context (`WithContext`) would then fail with `Context has
/// expired` when the returned actions are executed later, e.g. by `CheckConstraintsTransform`. Rebuild
/// the ordinary functions with the caller's context, which the caller keeps alive while it executes the
/// actions. Subqueries are skipped: they own their contexts.
class RebuildFunctionsWithContextVisitor : public InDepthQueryTreeVisitor<RebuildFunctionsWithContextVisitor>
{
public:
    explicit RebuildFunctionsWithContextVisitor(ContextPtr context_)
        : context(std::move(context_))
    {}

    void visitImpl(QueryTreeNodePtr & node)
    {
        auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->isOrdinaryCall())
            return;

        /// Functions that are not registered in `FunctionFactory` (e.g. `exists`) are resolved by the
        /// analyzer itself and keep their original resolution.
        auto resolver = FunctionFactory::instance().tryGet(function_node->getFunctionName(), context);
        if (!resolver)
            return;

        /// The argument names the analyzer passed are not kept in the query tree, but a function may
        /// depend on them: `formatRow` writes them to the header of the output format. Restore them
        /// from the expression as written.
        auto argument_columns = function_node->getArgumentColumns();
        const auto & arguments = function_node->getArguments().getNodes();
        for (size_t i = 0; i < arguments.size(); ++i)
            argument_columns[i].name = getArgumentName(arguments[i]);

        /// A function may also derive its result type from the argument names (a named `tuple`), and
        /// they may still differ from the names the analyzer passed. Such a function keeps the original
        /// resolution: the actions must produce the type the analyzer resolved.
        auto function_base = resolver->build(argument_columns);
        if (!function_base->getResultType()->equals(*function_node->getResultType()))
            return;

        function_node->resolveAsFunction(std::move(function_base));
    }

    static bool needChildVisit(QueryTreeNodePtr &, QueryTreeNodePtr & child)
    {
        return !child->as<QueryNode>() && !child->as<UnionNode>();
    }

private:
    /// A constant folded from an expression (`1 + 1`) has no original AST of its own, so it is
    /// named after the expression it was folded from (`plus(1, 1)`).
    static String getArgumentName(const QueryTreeNodePtr & argument)
    {
        if (const auto * column_node = argument->as<ColumnNode>())
            return column_node->getColumnName();
        if (argument->hasOriginalAST())
            return argument->getOriginalAST()->getColumnName();
        if (const auto * constant_node = argument->as<ConstantNode>(); constant_node && constant_node->hasSourceExpression())
            return getArgumentName(constant_node->getSourceExpression());
        return argument->formatASTForErrorMessage();
    }

    ContextPtr context;
};

/// The synthetic `SELECT` accepts aggregate and window functions, but standalone actions have no
/// aggregation or window step that would compute them: `PlannerActionsVisitor` would make their results
/// inputs of the actions, and a key or an index over such an expression would fail on every block with
/// `NOT_FOUND_COLUMN_IN_BLOCK`. Reject them, as `TreeRewriter` did. Subqueries are skipped: an `IN` set
/// subquery may aggregate.
class AssertNoAggregatesOrWindowsVisitor : public ConstInDepthQueryTreeVisitor<AssertNoAggregatesOrWindowsVisitor>
{
public:
    static void visitImpl(const QueryTreeNodePtr & node)
    {
        const auto * function_node = node->as<FunctionNode>();
        if (!function_node)
            return;

        if (function_node->isWindowCall())
            throw Exception(
                ErrorCodes::ILLEGAL_AGGREGATION,
                "Window function {} is found in a standalone expression",
                function_node->formatASTForErrorMessage());

        if (function_node->isAggregationCall())
            throw Exception(
                ErrorCodes::ILLEGAL_AGGREGATION,
                "Aggregate function {} is found in a standalone expression",
                function_node->formatASTForErrorMessage());
    }

    static bool needChildVisit(const QueryTreeNodePtr &, const QueryTreeNodePtr & child)
    {
        return !child->as<QueryNode>() && !child->as<UnionNode>();
    }
};

/// Whether the expression has something that `rewrite_in_to_join` can rewrite: a subquery,
/// or `IN` whose right side can name a table - an identifier or a table function. Any other right
/// side (a literal, `tuple`, `array`, or a constant expression such as `range(3)` or
/// `CAST([1, 2], 'Array(UInt8)')`) is a set of values, which the setting does not affect. Disabling
/// the setting for such an expression would only change what `getSetting('rewrite_in_to_join')`
/// returns inside it.
static bool hasSubqueryOrInOverTable(const IAST & ast)
{
    checkStackSize();

    if (ast.as<ASTSubquery>())
        return true;

    if (const auto * function = ast.as<ASTFunction>();
        function && functionIsInOrGlobalInOperator(function->name) && function->arguments && function->arguments->children.size() == 2)
    {
        const auto & set = function->arguments->children[1];
        if (set->as<ASTIdentifier>())
            return true;
        if (const auto * set_function = set->as<ASTFunction>();
            set_function && TableFunctionFactory::instance().isTableFunctionName(set_function->name))
            return true;
    }

    for (const auto & child : ast.children)
        if (child && hasSubqueryOrInOverTable(*child))
            return true;

    return false;
}

/// The standalone actions name a column by its name and a function or a constant by its action name
/// (`modulo(a, 2_UInt8)` for `a % 2`), and `PlannerActionsVisitor` reuses an action by its name. A
/// column may have the name of an action of the expression, e.g. a column named `modulo(a, 2_UInt8)`
/// next to `a % 2`. Then the function would be taken for the column, and the expression would silently
/// compute another value. Such columns are renamed to unique names in the query tree before the actions
/// are built, and their inputs get the original names back afterwards (`restoreRenamedInputs`).
///
/// A lambda argument may have the name of an action as well, e.g. `x -> x + (a + 1)` with the argument
/// named `plus(a, 1_UInt8)`. Then `PlannerActionsVisitor` would take the computed `a + 1` for the argument
/// in the body of the lambda. Such arguments are renamed to unique names, which are internal to the lambda.
///
/// The traversal follows what `PlannerActionsVisitor` names: it does not enter subqueries, tables, the
/// set of `IN`, or the arguments of `exists`, which have their own scopes.
class RenameColumnsCollidingWithActionNames
{
public:
    RenameColumnsCollidingWithActionNames(const PlannerContext & planner_context_, const NamesAndTypesList & available_columns_)
        : planner_context(planner_context_)
        , available_columns(available_columns_)
    {}

    void rename(QueryTreeNodePtr & expression_list)
    {
        /// A unique name must not be the name of another column, of an action, or of a lambda argument
        /// either, otherwise the renamed column would be merged with that one.
        NameSet taken_names;
        for (const auto & column : available_columns)
            taken_names.insert(column.name);

        size_t next_unique_name_index = 0;

        /// Renaming a column changes the action names of the functions over it, so a new action name may
        /// be the name of another column, which did not collide before: e.g. `modulo(a, 2_UInt8)` renamed to
        /// `__analyze_expression_column_0` makes `plus(modulo(a, 2_UInt8), 1_UInt8)` the action
        /// `plus(__analyze_expression_column_0, 1_UInt8)`, which may be a column as well. So the names are
        /// collected again after every replacement, until no column or lambda argument has the name of
        /// an action. Every round renames at least one more column or lambda argument of the expression, and a unique name is never an action name
        /// (the name of a function has parentheses, the name of a constant has the suffix of its type, the name
        /// of a lambda has an arrow), so the loop ends.
        while (true)
        {
            action_names.clear();
            column_names.clear();
            lambda_argument_names.clear();
            lambda_nodes.clear();
            node_to_name.clear();
            visited.clear();
            collect(expression_list);

            taken_names.insert(action_names.begin(), action_names.end());
            taken_names.insert(column_names.begin(), column_names.end());
            taken_names.insert(lambda_argument_names.begin(), lambda_argument_names.end());

            UnorderedMapWithMemoryTracking<String, String> new_renamed_columns;
            for (const auto & column_name : column_names)
            {
                if (!action_names.contains(column_name))
                    continue;

                String unique_name;
                do
                    unique_name = fmt::format("__analyze_expression_column_{}", next_unique_name_index++);
                while (taken_names.contains(unique_name));

                taken_names.insert(unique_name);
                new_renamed_columns.emplace(column_name, std::move(unique_name));
            }

            bool renamed_lambda_arguments = renameLambdaArgumentsCollidingWithActionNames(taken_names, next_unique_name_index);

            if (new_renamed_columns.empty())
            {
                if (renamed_lambda_arguments)
                    continue;
                break;
            }

            replaced.clear();
            replace(expression_list, new_renamed_columns);

            for (auto & [current_name, unique_name] : new_renamed_columns)
            {
                /// A column that was renamed already keeps its original name.
                String original_name = current_name;
                if (auto it = unique_to_original_names.find(current_name); it != unique_to_original_names.end())
                {
                    original_name = it->second;
                    unique_to_original_names.erase(it);
                }
                unique_to_original_names.emplace(unique_name, std::move(original_name));
            }
        }
    }

    /// Give the inputs of the renamed columns their original names back.
    void restoreRenamedInputs(ActionsDAG & actions) const
    {
        if (unique_to_original_names.empty())
            return;

        for (const auto * input : actions.getInputs())
        {
            if (auto it = unique_to_original_names.find(input->result_name); it != unique_to_original_names.end())
                const_cast<ActionsDAG::Node *>(input)->result_name = it->second;
        }
    }

private:
    /// Whether `node` is a column of the table, as opposed to an argument of a lambda or an `ALIAS` column.
    static bool isTableColumn(const ColumnNode & column_node)
    {
        if (column_node.hasExpression())
            return false;
        auto column_source = column_node.getColumnSourceOrNull();
        return column_source && column_source->getNodeType() == QueryTreeNodeType::TABLE;
    }

    template <typename Visitor>
    static void forEachExpressionChild(QueryTreeNodePtr & node, Visitor && visitor)
    {
        if (auto * list_node = node->as<ListNode>())
        {
            for (auto & child : list_node->getNodes())
                visitor(child);
        }
        else if (auto * function_node = node->as<FunctionNode>())
        {
            if (function_node->getFunctionName() == "exists")
                return;

            bool is_in_function = isNameOfInFunction(function_node->getFunctionName());
            auto & arguments = function_node->getArguments().getNodes();
            for (size_t i = 0; i < arguments.size(); ++i)
            {
                auto argument_type = arguments[i]->getNodeType();
                if ((is_in_function && i == 1) || argument_type == QueryTreeNodeType::QUERY || argument_type == QueryTreeNodeType::UNION
                    || argument_type == QueryTreeNodeType::TABLE || argument_type == QueryTreeNodeType::TABLE_FUNCTION)
                    continue;
                visitor(arguments[i]);
            }
        }
        else if (auto * lambda_node = node->as<LambdaNode>())
        {
            visitor(lambda_node->getExpression());
        }
    }

    void collect(QueryTreeNodePtr & node)
    {
        checkStackSize();

        if (!visited.insert(node.get()).second)
            return;

        auto node_type = node->getNodeType();
        if (node_type == QueryTreeNodeType::FUNCTION || node_type == QueryTreeNodeType::CONSTANT)
            action_names.insert(calculateActionNodeName(node, planner_context, node_to_name, /*use_column_identifier_as_action_node_name=*/ false));
        else if (const auto * column_node = node->as<ColumnNode>(); column_node && isTableColumn(*column_node))
            column_names.insert(column_node->getColumnName());
        else if (const auto * lambda_node = node->as<LambdaNode>())
        {
            /// A lambda is an action as well: `PlannerActionsVisitor` names its capture after its arguments
            /// and body (`x Int64 -> plus(x, 1_UInt8)`), so a column of that name would be taken for it.
            action_names.insert(calculateActionNodeName(node, planner_context, node_to_name, /*use_column_identifier_as_action_node_name=*/ false));

            /// Inside the lambda body its arguments are named by these names, so a column renamed to one
            /// of them would be taken for the argument instead of being captured.
            for (const auto & argument_name : lambda_node->getArguments().getNames())
                lambda_argument_names.insert(argument_name);

            lambda_nodes.push_back(node);
        }

        forEachExpressionChild(node, [this](QueryTreeNodePtr & child) { collect(child); });
    }

    void replace(QueryTreeNodePtr & node, const UnorderedMapWithMemoryTracking<String, String> & renamed_columns)
    {
        checkStackSize();

        if (const auto * column_node = node->as<ColumnNode>(); column_node && isTableColumn(*column_node))
        {
            if (auto it = renamed_columns.find(column_node->getColumnName()); it != renamed_columns.end())
                node = std::make_shared<ColumnNode>(NameAndTypePair{it->second, column_node->getColumnType()}, column_node->getColumnSourceWeak());
            return;
        }

        if (!replaced.insert(node.get()).second)
            return;

        forEachExpressionChild(node, [&](QueryTreeNodePtr & child) { replace(child, renamed_columns); });
    }

    /// Rename the arguments of the lambdas that have the name of an action. Returns whether any was renamed.
    bool renameLambdaArgumentsCollidingWithActionNames(NameSet & taken_names, size_t & next_unique_name_index)
    {
        bool renamed_any = false;
        for (const auto & lambda : lambda_nodes)
        {
            auto & lambda_node = lambda->as<LambdaNode &>();
            auto old_arguments = lambda_node.getArgumentsTyped();
            Names new_argument_names = old_arguments->getNames();

            UnorderedMapWithMemoryTracking<String, String> renamed_arguments;
            for (auto & argument_name : new_argument_names)
            {
                if (!action_names.contains(argument_name))
                    continue;

                String unique_name;
                do
                    unique_name = fmt::format("__analyze_expression_lambda_argument_{}", next_unique_name_index++);
                while (taken_names.contains(unique_name));

                taken_names.insert(unique_name);
                renamed_arguments.emplace(argument_name, unique_name);
                argument_name = std::move(unique_name);
            }

            if (renamed_arguments.empty())
                continue;

            auto new_arguments = std::make_shared<LambdaArgumentsNode>(std::move(new_argument_names));
            new_arguments->resolve(old_arguments->getTypes());
            lambda_node.getChildren()[0] = new_arguments;

            replaced.clear();
            replaceLambdaArguments(lambda_node.getExpression(), *old_arguments, new_arguments, renamed_arguments);
            renamed_any = true;
        }

        return renamed_any;
    }

    /// Bind the references to the arguments of a lambda in its body, including in nested lambdas, to its new arguments node,
    /// with the new names of the renamed arguments.
    void replaceLambdaArguments(
        QueryTreeNodePtr & node,
        const LambdaArgumentsNode & old_arguments,
        const LambdaArgumentsNodePtr & new_arguments,
        const UnorderedMapWithMemoryTracking<String, String> & renamed_arguments)
    {
        checkStackSize();

        if (const auto * column_node = node->as<ColumnNode>())
        {
            /// Every argument is bound to the new arguments node, also the ones that keep their names.
            if (column_node->getColumnSourceOrNull().get() == &old_arguments)
            {
                String name = column_node->getColumnName();
                if (auto it = renamed_arguments.find(name); it != renamed_arguments.end())
                    name = it->second;
                node = std::make_shared<ColumnNode>(NameAndTypePair{std::move(name), column_node->getColumnType()}, TableExpressionNodeWeakPtr(new_arguments));
            }
            return;
        }

        if (!replaced.insert(node.get()).second)
            return;

        forEachExpressionChild(
            node, [&](QueryTreeNodePtr & child) { replaceLambdaArguments(child, old_arguments, new_arguments, renamed_arguments); });
    }

    const PlannerContext & planner_context;
    const NamesAndTypesList & available_columns;
    QueryTreeNodeToName node_to_name;
    NameSet action_names;
    NameSet column_names;
    /// The names of the arguments of the lambdas of the expression.
    NameSet lambda_argument_names;
    /// The lambdas of the expression.
    QueryTreeNodes lambda_nodes;
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> visited;
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> replaced;
    /// The unique name of a renamed column -> its original name.
    UnorderedMapWithMemoryTracking<String, String> unique_to_original_names;
};

static CoreAnalysisResult buildExpressionCoreDAG(
    const ASTPtr & expression_ast,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context,
    bool build_subquery_sets,
    const std::optional<Names> & identifier_typo_hint_columns = {})
{
    /// Ensure the AST is an expression list, because QueryNode projection expects a ListNode.
    ASTPtr expr_list_ast = expression_ast;
    if (!expr_list_ast->as<ASTExpressionList>())
    {
        auto wrapper = make_intrusive<ASTExpressionList>();
        wrapper->children.push_back(expr_list_ast);
        expr_list_ast = wrapper;
    }

    const auto & ast_children = expr_list_ast->as<ASTExpressionList &>().children;

    /// Handle empty expression list (e.g., ORDER BY tuple() produces no key columns,
    /// or missing PARTITION BY produces an empty partition key).
    /// Return an empty DAG with no inputs — callers like getRequiredColumns()
    /// must see an empty list, not all table columns.
    if (ast_children.empty())
        return {ActionsDAG(), {}, {}, {}};

    /// Collect AST column names in both conventions so that any post-processing
    /// branch (alias-projecting or AST-name override) can pick the right one
    /// without re-running the analyzer.
    /// NOTE: these names are preliminary; if the Analyzer rewrites the projection
    /// (e.g. IN → has/equals), the count may change. The caller re-derives names
    /// from the resolved projection if needed.
    std::vector<String> ast_column_names_no_aliases;
    std::vector<String> ast_column_names_with_aliases;
    ast_column_names_no_aliases.reserve(ast_children.size());
    ast_column_names_with_aliases.reserve(ast_children.size());
    for (const auto & child : ast_children)
    {
        ast_column_names_no_aliases.push_back(child->getColumnName());
        ast_column_names_with_aliases.push_back(child->getAliasOrColumnName());
    }

    auto execution_context = Context::createCopy(context);

    /// The Analyzer keeps scalar subqueries in the query tree, while the legacy
    /// `TreeRewriter` executes them before compiling a standalone expression.
    /// Do the same on a private AST copy: standalone actions have no surrounding
    /// query plan that would otherwise evaluate a scalar subquery at execution
    /// time.  In particular, row-policy actions used below a `Merge` read must
    /// receive the scalar value rather than a set placeholder.
    ASTPtr expression_ast_for_analysis = expr_list_ast->clone();

    /// Inline SQL UDFs before that, mirroring `TreeRewriter::normalize`, which expands them ahead of
    /// `executeScalarSubqueries`.  The Analyzer inlines a SQL UDF only later, in
    /// `QueryAnalyzer::resolveFunction`, so a scalar subquery hidden inside a UDF body would survive
    /// the visitor below and reach the DAG as a plain `QueryNode`.  A row policy such as
    /// `USING udf(x)` with `CREATE FUNCTION udf AS x -> x <= (SELECT max(v) FROM limits)` then filters
    /// against an unevaluated subquery and silently returns too few rows when the table is read
    /// through `Merge`.  Callers that store the expanded AST in table metadata (`IndexDescription`,
    /// `ConstraintsDescription`) inline the UDFs themselves before calling here; the pass is
    /// idempotent, and callers that receive the expression outside DDL have no other chance.
    if (!UserDefinedSQLFunctionFactory::instance().empty())
        UserDefinedSQLFunctionVisitor::visit(expression_ast_for_analysis, execution_context);

    Scalars scalars;
    Scalars local_scalars;
    ExecuteScalarSubqueriesMatcher::Data scalar_subquery_data{
        WithContext{execution_context},
        0,
        scalars,
        local_scalars,
        false,
        false,
        false,
        std::nullopt};
    ExecuteScalarSubqueriesVisitor(scalar_subquery_data).visit(expression_ast_for_analysis);

    if (execution_context->hasQueryContext())
    {
        for (const auto & scalar : scalars)
            execution_context->getQueryContext()->addScalar(scalar.first, scalar.second);
    }

    /// `rewrite_in_to_join` turns `x IN (SELECT ...)` into a correlated `EXISTS`, whose subquery
    /// only the planner of a whole query can execute. Standalone actions are executed on a block
    /// alone (e.g. by `CheckConstraintsTransform`), so keep the plain `IN` with its set.
    /// The setting is changed only for an expression that it can rewrite: the functions of the
    /// expression read the settings of this context as well (`getSetting`). It is changed after the
    /// scalar subqueries are executed above, because they are whole queries, evaluated with the
    /// settings of the caller.
    if (hasSubqueryOrInOverTable(*expression_ast_for_analysis))
        execution_context->setSetting("rewrite_in_to_join", false);

    /// Analyze over the referenced columns only.  The suggestions for a typo still come from every
    /// available column, as they would if the expression were analyzed over all of them.
    NamesAndTypesList columns_for_dummy;
    const NamesAndTypesList * typo_correction_columns = nullptr;
    if (auto referenced_columns = getReferencedColumns(*expression_ast_for_analysis, available_columns))
    {
        typo_correction_columns = &available_columns;

        /// Keep one real column when nothing is referenced, so that the `_dummy` column below is
        /// only ever added for a genuinely empty column list.
        if (referenced_columns->empty())
            referenced_columns->push_back(available_columns.front());

        columns_for_dummy = std::move(*referenced_columns);
    }
    else
    {
        columns_for_dummy = available_columns;
    }

    /// StorageDummy requires at least one column.  When the expression is constant
    /// (e.g. a constant TTL like '2000-10-10'::DateTime), available_columns may be empty.
    if (columns_for_dummy.empty())
        columns_for_dummy.emplace_back("_dummy", make_intrusive<DataTypeUInt8>());

    /// `available_columns` may contain duplicate names: a flattened Tuple sub-column
    /// (e.g. `n.a` from `n Tuple(a)`) can coincide with a separate physical column
    /// literally named `n.a`.  `ColumnsDescription::add` rejects such a duplicate with
    /// `ILLEGAL_COLUMN`, which would mask the storage-level validation that reports this
    /// collision with a clearer error.  Keep only the first occurrence of each name here
    /// (it is irrelevant for analysis which one we keep — the schema is rejected anyway),
    /// preserving the legacy behaviour of `TreeRewriter`, which tolerated such lists.
    {
        NameSet seen_names;
        std::erase_if(columns_for_dummy, [&](const auto & elem) { return !seen_names.insert(elem.name).second; });
    }

    ColumnsDescription columns_description(columns_for_dummy);
    auto storage = std::make_shared<StorageDummy>(StorageID{"_analyze_expression_db", "_analyze_expression_table"}, columns_description);

    /// `StorageDummy` adds its own `_table` and `_database` virtual columns.  They are not inputs of
    /// the expression: the block it is later executed on contains only `available_columns`, so an
    /// expression such as `INDEX idx length(_table) TYPE minmax` would be accepted here and then fail
    /// on every `INSERT` with `NOT_FOUND_COLUMN_IN_BLOCK`.  Drop them, so that such an identifier is
    /// rejected with `UNKNOWN_IDENTIFIER`.  A caller that does provide
    /// a virtual column passes it in `available_columns`, which makes it a regular column here.
    {
        StorageInMemoryMetadata metadata_without_virtuals;
        metadata_without_virtuals.setColumns(columns_description);
        storage->setInMemoryMetadata(metadata_without_virtuals);
    }

    QueryTreeNodePtr fake_table_expression = std::make_shared<TableNode>(storage, execution_context);

    auto global_planner_context = std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{});
    auto planner_context = std::make_shared<PlannerContext>(execution_context, global_planner_context, SelectQueryOptions{});

    /// Under a materialized view the subqueries of the expression read the source table from the inserted block,
    /// as the rest of the view's query does.
    const StoragePtr view_source = getViewSourceIfRead(execution_context, /* reads_view_source */ true);

    QueryAnalyzer analyzer(
        /* only_analyze */ true, /* positional_arguments_already_resolved */ false, /* replaced_storage */ nullptr,
        /* view_source_in_subqueries */ view_source != nullptr,
        /* allow_compound_table_identifier_qualification */ true, identifier_typo_hint_columns, typo_correction_columns);

    auto query_node = std::make_shared<QueryNode>(execution_context);

    /// Analyzer error messages end with `In scope {}`, formatting the scope node - which here is the
    /// synthetic `SELECT ... FROM _analyze_expression_db._analyze_expression_table` wrapper built
    /// above. Reporting it would expose an internal name in a user-facing DDL error such as
    /// `ALTER TABLE t ADD INDEX i ix TYPE minmax GRANULARITY 1`. The scope of a standalone
    /// expression is the expression itself, so make `formatASTForErrorMessage` print that instead
    /// (it prefers the original AST when one is set). Use the AST as the user wrote it, before UDF
    /// inlining and scalar subquery substitution above rewrote a private copy of it.
    query_node->setOriginalAST(expr_list_ast);

    auto expression_list = buildQueryTree(expression_ast_for_analysis, execution_context);

    query_node->getProjectionNode() = expression_list;
    query_node->getJoinTreeNode() = fake_table_expression;

    QueryTreeNodePtr query_tree = query_node;
    analyzer.resolve(query_tree, nullptr, execution_context);

    query_node = std::static_pointer_cast<QueryNode>(query_tree);
    expression_list = query_node->getProjectionNode();

    AssertNoAggregatesOrWindowsVisitor().visit(expression_list);

    RebuildFunctionsWithContextVisitor(context).visit(expression_list);

    RenameColumnsCollidingWithActionNames rename_colliding_columns(*planner_context, available_columns);
    rename_colliding_columns.rename(expression_list);

    collectSourceColumns(expression_list, planner_context, false);
    collectSets(expression_list, *planner_context);

    ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
    auto [actions, correlated_subtrees] = buildActionsDAGFromExpressionNode(
        expression_list,
        {},
        planner_context,
        empty_correlated_columns_set,
        false /* use_column_identifier_as_action_node_name */);
    /// The actions would expect the result of a correlated subquery as an input, which the block
    /// they are executed on does not have.
    correlated_subtrees.assertEmpty("in standalone expressions");

    /// Convert each subquery set's query tree into a query plan so the set becomes
    /// buildable (a `FutureSetFromSubquery` created by `collectSets` only carries a
    /// query tree; `buildSetInplace` needs a query plan as its `source`).  This must
    /// always run so the set can be built later, whether eagerly here or lazily by the
    /// caller.
    for (auto & subquery_set : planner_context->getPreparedSets().getSubqueries())
    {
        auto subquery_tree = subquery_set->detachQueryTree();
        if (subquery_tree)
        {
            /// The expression is resolved by running `QueryAnalyzer` directly rather than the whole
            /// `QueryAnalysisPass`, so the unique `__tableN` table aliases that pass appends at the
            /// end were never created.  Without them `GlobalPlannerContext::createColumnIdentifier`
            /// derives the identifier from the bare column name, and a set subquery reading the same
            /// column name from two sources (e.g. `x IN (SELECT id FROM (SELECT id FROM t))`) makes
            /// the planner throw "Column identifier id is already registered".  Assign the aliases
            /// here, exactly like the other places that plan a detached set subquery.
            createUniqueAliasesIfNecessary(subquery_tree, execution_context);

            auto subquery_options = SelectQueryOptions{}.subquery();
            if (view_source)
            {
                replaceStorageInQueryTree(subquery_tree, execution_context, view_source);
                subquery_options.view_source_in_subqueries = true;
            }
            /// Mirror `Planner::addBuildSubqueriesForSetsStepIfNeeded`: the set is built
            /// here (via `buildSetInplace`) before the surrounding query materializes its
            /// CTEs, so the set subquery must materialize any `WITH ... AS MATERIALIZED`
            /// CTEs it references itself.  Without this, the set could read an
            /// unmaterialized CTE.
            subquery_options.forceMaterializeCTE();
            subquery_options.ignore_limits = false;
            /// Collect the filters of the subquery like `Planner::addBuildSubqueriesForSetsStepIfNeeded`
            /// does, otherwise e.g. `optimize_skip_unused_shards` cannot prune the shards of a
            /// `Distributed` table read by the subquery.
            Planner subquery_planner(
                subquery_tree,
                subquery_options,
                std::make_shared<GlobalPlannerContext>(
                    nullptr, nullptr, nullptr, collectFiltersForAnalysis(subquery_tree, subquery_options, nullptr)));
            subquery_planner.buildQueryPlanIfNeeded();
            auto subquery_plan = std::move(subquery_planner).extractQueryPlan();
            subquery_set->setQueryPlan(std::make_unique<QueryPlan>(std::move(subquery_plan)));
        }
    }

    /// Build subquery sets in place AFTER constructing the DAG.  Building before
    /// DAG construction would make the sets "ready", causing PlannerActionsVisitor
    /// to constant-fold expressions like exists((SELECT 1)) — which then fails the
    /// "key cannot contain constants" check for partition/sorting keys.
    /// By building after, the DAG sees unready sets and keeps them as function calls.
    /// The sets are still ready by the time the expression is actually evaluated
    /// (e.g. during TTL checks, constraint validation, or INSERT).
    ///
    /// Skipped when `build_subquery_sets` is false: some callers build the sets
    /// themselves at the correct time (e.g. constraint checks at insert time via
    /// `VirtualColumnUtils::buildSetsForDAG`).  Executing the subquery here would run
    /// a nested pipeline that reports progress on the outer query's context, breaking
    /// the INSERT protocol handshake (a stray `Progress` packet before the sample block).
    PreparedSets::Subqueries unbuilt_subquery_sets;
    if (!build_subquery_sets)
    {
        unbuilt_subquery_sets = planner_context->getPreparedSets().getSubqueries();
    }
    else
    {
        for (auto & subquery_set : planner_context->getPreparedSets().getSubqueries())
            subquery_set->buildSetInplace(execution_context);

        /// After building subquery sets in place, mark the corresponding DAG column
        /// nodes as deterministic constants.  The sets have been evaluated and are now
        /// fixed values, so assertDeterministic() should not reject them (e.g. when
        /// used in partition key expressions like PARTITION BY exists((SELECT 1))).
        /// Identify set columns by their data type (`DataTypeSet`), not by name prefix
        /// alone — a user may legally have a column named `__set_x`, and we must not
        /// flip its `is_deterministic_constant` flag based on the name.
        for (const auto & node : actions.getNodes())
        {
            if (node.type == ActionsDAG::ActionType::COLUMN
                && node.result_type
                && node.result_type->getTypeId() == TypeIndex::Set
                && !node.is_deterministic_constant)
            {
                const_cast<ActionsDAG::Node &>(node).is_deterministic_constant = true;
            }
        }
    }

    /// FunctionIndexHint hides its column arguments in an internal ActionsDAG,
    /// making them invisible as inputs of the main DAG.  For key expression
    /// analysis (e.g. partition key minmax index), those columns must be visible
    /// so that getRequiredColumnsWithTypes() reports them.
    std::vector<std::pair<String, DataTypePtr>> index_hint_columns;
    for (const auto & node : actions.getNodes())
    {
        if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base)
        {
            if (const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(node.function_base.get()))
            {
                if (const auto * index_hint = typeid_cast<const FunctionIndexHint *>(adaptor->getFunction().get()))
                {
                    for (const auto * input : index_hint->getActions().getInputs())
                        index_hint_columns.emplace_back(input->result_name, input->result_type);
                }
            }
        }
    }
    for (const auto & [name, type] : index_hint_columns)
    {
        bool found = false;
        for (const auto * existing : actions.getInputs())
        {
            if (existing->result_name == name)
            {
                found = true;
                break;
            }
        }
        if (!found)
            actions.addInput(name, type);
    }

    rename_colliding_columns.restoreRenamedInputs(actions);

    /// The synthetic `_dummy` column (added above when `available_columns` was empty, so
    /// that `StorageDummy` stays constructible) must remain internal: it exists only to let
    /// a genuinely constant expression be analyzed, not to expand the set of identifiers a
    /// user expression may reference.  If the original column list was empty but analysis
    /// still required an input, the expression resolved a name (e.g. a zero-column table
    /// key like `ORDER BY _dummy`) that is not a real column.  Reject it here — fail-close —
    /// instead of producing an `ExpressionActions` that requires a column absent from the
    /// table metadata and only fails later when executed against a real block.
    if (available_columns.empty() && !actions.getInputs().empty())
        throw Exception(
            ErrorCodes::UNKNOWN_IDENTIFIER,
            "Unknown column '{}': the expression is analyzed over an empty set of columns and must be constant",
            actions.getInputs().front()->result_name);

    return {std::move(actions), std::move(ast_column_names_no_aliases), std::move(ast_column_names_with_aliases), std::move(unbuilt_subquery_sets)};
}

/// Sort DAG nodes by their position in `available_columns` (table/header order).
/// `PlannerActionsVisitor` registers inputs in expression first-use order, while the
/// callers expect the source columns in header order; the relative order
/// is observable through `ActionsDAG::updateHeader` (and thus `FilterStep` headers).
static void sortNodesByAvailableColumnsOrder(
    std::vector<const ActionsDAG::Node *> & nodes, const NamesAndTypesList & available_columns)
{
    std::unordered_map<std::string_view, size_t> available_positions;
    available_positions.reserve(available_columns.size());
    size_t position = 0;
    for (const auto & column : available_columns)
        available_positions.emplace(column.name, position++);

    std::stable_sort(nodes.begin(), nodes.end(),
        [&](const ActionsDAG::Node * lhs, const ActionsDAG::Node * rhs)
        {
            const auto lhs_it = available_positions.find(lhs->result_name);
            const auto rhs_it = available_positions.find(rhs->result_name);
            const size_t lhs_pos = lhs_it == available_positions.end() ? available_positions.size() : lhs_it->second;
            const size_t rhs_pos = rhs_it == available_positions.end() ? available_positions.size() : rhs_it->second;
            return lhs_pos < rhs_pos;
        });
}

/// The AST-style name of a constant: its literal spelling if a literal with this spelling has the
/// type of the constant, e.g. `1` for `1_UInt8`. Otherwise the spelling alone would not identify
/// the constant - `toUInt128(1)` is printed as `'1'`, a `String` - so name it as a `_CAST` of
/// the spelling to its type, which keeps a typed key subexpression from matching a predicate over
/// another type.
static String getConstantASTName(const ColumnConst & constant, const DataTypePtr & type)
{
    Field field = constant.getField();
    String spelling = applyVisitor(FieldVisitorToString(), field);

    ParserExpression parser;
    const char * begin = spelling.data();
    String error_message;
    ASTPtr ast = tryParseQuery(
        parser, begin, spelling.data() + spelling.size(), error_message, /*hilite=*/ false, "constant", /*allow_multi_statements=*/ false,
        /*max_query_size=*/ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS, /*skip_insignificant=*/ true);
    if (const auto * literal = ast ? ast->as<ASTLiteral>() : nullptr)
    {
        if (applyVisitor(FieldToDataType(), literal->value)->equals(*type))
            return spelling;
    }

    return "_CAST(" + spelling + ", " + quoteString(type->getName()) + ")";
}

/// Apply the `add_aliases=false` post-processing branch in place: rebuild constant
/// and function `result_name`s in AST style (so KeyCondition can match subexpression
/// names against WHERE clause names), override top-level output names from
/// `ast_column_names`, and append source columns to outputs.
static void applyASTNamingAndAppendSourceColumns(
    ActionsDAG & actions, const std::vector<String> & ast_column_names, const NamesAndTypesList & available_columns, const ContextPtr & context)
{
    auto & outputs = actions.getOutputs();

    /// Rename constant and function nodes to match AST naming conventions.
    /// PlannerActionsVisitor names constants with type suffixes (e.g. "1_UInt8"),
    /// while the AST-based name has none (e.g. "1").
    /// KeyCondition matches key subexpression names against WHERE clause names
    /// derived from ASTs, so intermediate nodes must use AST-compatible naming.
    /// Process in topological order (getNodes() returns leaves first) so that
    /// function node names are rebuilt from already-renamed children.
    for (const auto & node : actions.getNodes())
    {
        /// A lambda - a capture function or a constant-folded one (a `ColumnFunction`, which holds only its
        /// captured values, not its body) - is named `lambda(tuple(args), body)`, the way `KeyCondition`
        /// names the same lambda in the query, so a key subexpression with a lambda
        /// (`xxHash64(arrayMap(x -> x + 1, arr))`) still matches the predicate.
        if ((node.type == ActionsDAG::ActionType::COLUMN || node.type == ActionsDAG::ActionType::FUNCTION)
            && node.result_type && WhichDataType(node.result_type).isFunction())
        {
            const_cast<ActionsDAG::Node &>(node).result_name = RPNBuilderTreeNode(&node, context).getColumnName();
        }
        else if (node.type == ActionsDAG::ActionType::COLUMN
            && node.column && isColumnConst(*node.column)
            && (!node.result_type || node.result_type->getTypeId() != TypeIndex::Set))
        {
            const auto & constant = assert_cast<const ColumnConst &>(*node.column);
            const_cast<ActionsDAG::Node &>(node).result_name = getConstantASTName(constant, node.result_type);
        }
        else if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base)
        {
            WriteBufferFromOwnString buf;
            buf << node.function_base->getName() << '(';
            for (size_t i = 0; i < node.children.size(); ++i)
            {
                if (i > 0)
                    buf << ", ";
                buf << node.children[i]->result_name;
            }
            buf << ')';
            const_cast<ActionsDAG::Node &>(node).result_name = buf.str();
        }
    }

    /// Rename outputs to match AST column names (overrides the above for
    /// top-level expressions where AST formatting may differ from the
    /// recursive function-name rebuild).
    ///
    /// An output can be an input node itself (e.g. a SQL UDF `x -> x` applied to a column) or
    /// a node shared by several outputs. Renaming such a node in place would change the
    /// required input name or the name of another output, so add an alias for it instead.
    for (size_t i = 0; i < outputs.size(); ++i)
    {
        if (outputs[i]->result_name == ast_column_names[i])
            continue;

        bool is_shared = outputs[i]->type == ActionsDAG::ActionType::INPUT;
        for (size_t j = 0; j < outputs.size() && !is_shared; ++j)
            is_shared = j != i && outputs[j] == outputs[i];

        if (is_shared)
            outputs[i] = &actions.addAlias(*outputs[i], ast_column_names[i]);
        else
            const_cast<ActionsDAG::Node *>(outputs[i])->result_name = ast_column_names[i];
    }

    /// Keep one output per name: an expression listed twice (e.g. a column used by two skip indices
    /// in the combined recalculation list of `MutateTask`) produces a single column. A
    /// duplicate column in the result block would be written twice by the part writer.
    {
        NameSet seen_names;
        std::erase_if(outputs, [&](const ActionsDAG::Node * output) { return !seen_names.insert(output->result_name).second; });
    }

    /// Add source columns to outputs: `buildActionsDAGFromExpressionNode` only outputs the
    /// expression results, while the callers of this mode expect all source columns in the output.
    ///
    /// The callers expect the source columns in `available_columns` (table/header)
    /// order, while `PlannerActionsVisitor` registers inputs in first-use order.  The
    /// relative order of these appended columns is observable: `ActionsDAG::updateHeader`
    /// (and thus `FilterStep`/`ExpressionStep` headers) materializes outputs in output
    /// order, so e.g. a row-policy filter `b > a` over header `[a, b, c]` would otherwise
    /// produce header `[b, a, c]` after the filter column is removed.  Sort the appended
    /// inputs by their position in `available_columns`.
    std::vector<const ActionsDAG::Node *> inputs_to_add;
    for (const auto * input : actions.getInputs())
    {
        bool already_in_outputs = false;
        for (const auto * output : outputs)
        {
            if (output == input)
            {
                already_in_outputs = true;
                break;
            }
        }
        if (!already_in_outputs)
            inputs_to_add.push_back(input);
    }

    sortNodesByAvailableColumnsOrder(inputs_to_add, available_columns);

    for (const auto * input : inputs_to_add)
        outputs.push_back(input);
}

ActionsDAG analyzeExpressionToActionsDAG(
    const ASTPtr & expression_ast,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context,
    bool add_aliases,
    bool project_result,
    bool build_subquery_sets,
    std::vector<FutureSetFromSubqueryPtr> * unbuilt_subquery_sets)
{
    auto core = buildExpressionCoreDAG(expression_ast, available_columns, context, build_subquery_sets);
    if (unbuilt_subquery_sets)
        *unbuilt_subquery_sets = std::move(core.unbuilt_subquery_sets);
    auto & actions = core.actions;
    auto & ast_column_names = add_aliases ? core.ast_column_names_with_aliases : core.ast_column_names_no_aliases;

    /// Empty AST → empty DAG (preserves the early-return behavior of the old code path).
    if (ast_column_names.empty() && actions.getOutputs().empty())
        return std::move(actions);

    auto & outputs = actions.getOutputs();

    /// The Analyzer may rewrite the projection (e.g. `IN column` → `has()`/`equals()`),
    /// changing the number of output columns.  When that happens, fall back to using
    /// the DAG's own output names — callers that need specific AST-based names will
    /// still work because the Analyzer preserves semantics.
    if (outputs.size() != ast_column_names.size())
    {
        ast_column_names.clear();
        ast_column_names.reserve(outputs.size());
        for (const auto * output : outputs)
            ast_column_names.push_back(output->result_name);
    }

    if (add_aliases && project_result)
    {
        /// Project to only the expression columns, renamed to match AST column names.
        NamesWithAliases rename_pairs;
        rename_pairs.reserve(outputs.size());

        for (size_t i = 0; i != outputs.size(); ++i)
            rename_pairs.emplace_back(outputs[i]->result_name, ast_column_names[i]);

        actions.project(rename_pairs);
    }
    else if (add_aliases && !project_result)
    {
        /// Add aliases for the projection outputs, append all source columns to
        /// outputs, then prune outputs to (alias names ∪ source-column names).
        /// Without the pruning step the DAG keeps the original non-aliased
        /// expression output alongside the alias (e.g. `expr AS x` would expose
        /// both `expr` and `x`).
        /// Source columns must be appended to outputs before `removeUnusedActions`
        /// because the `NameSet` overload looks only at outputs — inputs are not
        /// reachable by name there.
        NamesWithAliases rename_pairs;
        rename_pairs.reserve(outputs.size());
        NameSet required_names;
        required_names.reserve(outputs.size() + actions.getInputs().size());

        for (size_t i = 0; i != outputs.size(); ++i)
        {
            rename_pairs.emplace_back(outputs[i]->result_name, ast_column_names[i]);
            required_names.insert(ast_column_names[i]);
        }

        actions.addAliases(rename_pairs);

        /// Rebuild outputs as source columns (inputs, in source order) first, then the
        /// expression aliases, so the header is `[source columns..., expression aliases...]`.
        /// `FilterStep`/`ActionsDAG::updateHeader` materialize the result block in
        /// output order, and the sole caller of this mode
        /// (`ReadFinalForExternalReplicaStorage`, which keeps the filter column) relies
        /// on the source-columns-first shape — appending the inputs after the aliases
        /// would reorder the storage read header.
        std::vector<const ActionsDAG::Node *> inputs = actions.getInputs();
        sortNodesByAvailableColumnsOrder(inputs, available_columns);
        std::vector<const ActionsDAG::Node *> ordered_outputs;
        ordered_outputs.reserve(inputs.size() + outputs.size());
        for (const auto * input : inputs)
        {
            ordered_outputs.push_back(input);
            required_names.insert(input->result_name);
        }
        for (const auto * output : outputs)
        {
            /// Skip outputs that are themselves source-column inputs: they are already
            /// added above and must not be duplicated (e.g. a bare-column expression).
            if (std::find(inputs.begin(), inputs.end(), output) == inputs.end())
                ordered_outputs.push_back(output);
        }
        outputs = std::move(ordered_outputs);

        actions.removeUnusedActions(required_names);
    }
    else
    {
        applyASTNamingAndAppendSourceColumns(actions, ast_column_names, available_columns, context);
    }

    return std::move(actions);
}

ExpressionActionsPtr analyzeExpressionToActions(
    const ASTPtr & expression_ast,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context,
    bool add_aliases,
    CompileExpressions compile_expressions,
    bool build_subquery_sets)
{
    auto dag = analyzeExpressionToActionsDAG(
        expression_ast, available_columns, context, add_aliases, /* project_result */ true, build_subquery_sets);
    /// `ExpressionActions` gets `project_inputs = add_aliases`: with `project_result = true` the DAG
    /// projects to the expression columns exactly when the aliases are added.
    return std::make_shared<ExpressionActions>(std::move(dag), ExpressionActionsSettings(context, compile_expressions), add_aliases);
}

AnalyzedExpressionWithSampleBlock analyzeExpressionToActionsAndSampleBlock(
    const ASTPtr & expression_ast,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context,
    CompileExpressions compile_expressions,
    const std::optional<Names> & identifier_typo_hint_columns)
{
    auto core = buildExpressionCoreDAG(
        expression_ast, available_columns, context, /* build_subquery_sets */ true, identifier_typo_hint_columns);
    auto & actions = core.actions;

    if (actions.getOutputs().empty() && core.ast_column_names_no_aliases.empty())
    {
        AnalyzedExpressionWithSampleBlock result;
        result.expression = std::make_shared<ExpressionActions>(std::move(actions), ExpressionActionsSettings(context, compile_expressions));
        return result;
    }

    auto & outputs = actions.getOutputs();

    auto & names_no_aliases = core.ast_column_names_no_aliases;
    auto & names_with_aliases = core.ast_column_names_with_aliases;

    /// Wildcard / matcher expansion changes the number of resolved outputs.
    /// Fall back to DAG-generated names in that case so that downstream
    /// consistency checks (e.g. `column_names.size() != sample_block.columns()`)
    /// fire on the projected sample block.
    if (outputs.size() != names_no_aliases.size())
    {
        names_no_aliases.clear();
        names_with_aliases.clear();
        names_no_aliases.reserve(outputs.size());
        names_with_aliases.reserve(outputs.size());
        for (const auto * output : outputs)
        {
            names_no_aliases.push_back(output->result_name);
            names_with_aliases.push_back(output->result_name);
        }
    }

    /// Build the projected sample block from a clone of the DAG, before any
    /// AST-style renaming or source-column appending is applied to the original.
    Block sample_block;
    {
        auto sample_dag = actions.clone();
        NamesWithAliases rename_pairs;
        rename_pairs.reserve(outputs.size());
        const auto & sample_outputs = sample_dag.getOutputs();
        for (size_t i = 0; i != sample_outputs.size(); ++i)
            rename_pairs.emplace_back(sample_outputs[i]->result_name, names_with_aliases[i]);
        sample_dag.project(rename_pairs);
        sample_block = ExpressionActions(std::move(sample_dag), ExpressionActionsSettings(context)).getSampleBlock();
    }

    /// Apply AST-style intermediate renaming and append source columns to outputs.
    applyASTNamingAndAppendSourceColumns(actions, names_no_aliases, available_columns, context);

    AnalyzedExpressionWithSampleBlock result;
    result.expression = std::make_shared<ExpressionActions>(std::move(actions), ExpressionActionsSettings(context, compile_expressions));
    result.sample_block = std::move(sample_block);
    return result;
}

}
