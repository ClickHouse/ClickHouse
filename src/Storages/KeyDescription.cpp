#include <Storages/KeyDescription.h>
#include <Storages/VirtualColumnUtils.h>
#include <DataTypes/TypeTree.h>

#include <Functions/IFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTFunction.h>
#include <Interpreters/ExpressionActions.h>
#include <Planner/AnalyzeExpression.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/extractKeyExpressionList.h>
#include <Common/quoteString.h>
#include <Common/SessionTimezoneBlockerInThread.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int DATA_TYPE_CANNOT_BE_USED_IN_KEY;
}

KeyDescription::KeyDescription(const KeyDescription & other)
    : definition_ast(other.definition_ast ? other.definition_ast->clone() : nullptr)
    , expression_list_ast(other.expression_list_ast ? other.expression_list_ast->clone() : nullptr)
    , sample_block(other.sample_block)
    , column_names(other.column_names)
    , reverse_flags(other.reverse_flags)
    , data_types(other.data_types)
    , additional_columns(other.additional_columns)
    , sort_order_id(other.sort_order_id)
    , has_sort_order_id(other.has_sort_order_id)
    , use_pre_26_9_modulo(other.use_pre_26_9_modulo)
{
    if (other.expression)
        expression = other.expression->clone();
}

KeyDescription & KeyDescription::operator=(const KeyDescription & other)
{
    if (&other == this)
        return *this;

    if (other.definition_ast)
        definition_ast = other.definition_ast->clone();
    else
        definition_ast.reset();

    if (other.expression_list_ast)
        expression_list_ast = other.expression_list_ast->clone();
    else
        expression_list_ast.reset();

    if (other.expression)
        expression = other.expression->clone();
    else
        expression.reset();

    sample_block = other.sample_block;
    column_names = other.column_names;
    reverse_flags = other.reverse_flags;
    data_types = other.data_types;

    if (!additional_columns.empty() && other.additional_columns.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong key assignment, losing additional_columns");

    additional_columns = other.additional_columns;
    sort_order_id = other.sort_order_id;
    has_sort_order_id = other.has_sort_order_id;
    use_pre_26_9_modulo = other.use_pre_26_9_modulo;
    return *this;
}

void KeyDescription::recalculateWithNewAST(
    const ASTPtr & new_ast,
    const ColumnsDescription & columns,
    const VirtualColumnsDescription & virtuals,
    const ContextPtr & context,
    const std::optional<Names> & hint_columns)
{
    *this = getKeyFromAST(new_ast, columns, virtuals, context, additional_columns, hint_columns, use_pre_26_9_modulo);
}

void KeyDescription::recalculateWithNewColumns(
    const ColumnsDescription & new_columns,
    const VirtualColumnsDescription & virtuals,
    const ContextPtr & context)
{
    *this = getKeyFromAST(definition_ast, new_columns, virtuals, context, additional_columns, {}, use_pre_26_9_modulo);
}

bool KeyDescription::moduloToModuloLegacyRecursive(ASTPtr node_expr)
{
    if (!node_expr)
        return false;

    auto * function_expr = node_expr->as<ASTFunction>();
    bool modulo_in_ast = false;
    if (function_expr)
    {
        if (function_expr->name == "modulo")
        {
            function_expr->name = "moduloLegacy";
            modulo_in_ast = true;
        }
        if (function_expr->arguments)
        {
            auto children = function_expr->arguments->children;
            for (const auto & child : children)
                modulo_in_ast |= moduloToModuloLegacyRecursive(child);
        }
    }

    return modulo_in_ast;
}

/// Keep the executable key names distinct so a query using current modulo semantics
/// cannot be matched directly to a key written with pre-26.9 semantics.
static bool rewritePre2609ModuloFunctions(IAST & ast)
{
    bool changed = false;
    if (auto * function = ast.as<ASTFunction>())
    {
        const char * replacement = nullptr;
        if (function->name == "modulo")
            replacement = "moduloPre2609";
        else if (function->name == "tupleModulo")
            replacement = "tupleModuloPre2609";
        else if (function->name == "tupleModuloByNumber")
            replacement = "tupleModuloPre2609ByNumber";

        if (replacement)
        {
            function->name = replacement;
            changed = true;
        }
    }

    for (auto & child : ast.children)
        changed |= rewritePre2609ModuloFunctions(*child);
    return changed;
}

ASTPtr KeyDescription::rewritePre2609Modulo(const ASTPtr & ast)
{
    if (!ast)
        return ast;

    auto rewritten = ast->clone();
    FunctionNameNormalizer::visit(rewritten.get());
    return rewritePre2609ModuloFunctions(*rewritten) ? rewritten : ast;
}

/// Build expression_list_ast, column_names, and reverse_flags from key children and additional columns.
static std::tuple<ASTPtr, Names, std::vector<bool>> buildKeyColumns(
    const ASTPtr & key_expression_list,
    const NamesAndTypesList & additional_columns)
{
    auto expression_list_ast = make_intrusive<ASTExpressionList>();
    Names column_names;
    std::vector<bool> reverse_flags;

    for (const auto & child : key_expression_list->children)
    {
        auto real_key = child;
        if (auto * elem = child->as<ASTStorageOrderByElement>())
        {
            real_key = elem->children.front();
            reverse_flags.emplace_back(elem->direction < 0);
        }

        expression_list_ast->children.push_back(real_key);
        column_names.emplace_back(real_key->getColumnName());
    }

    for (const auto & col : additional_columns)
    {
        if (std::ranges::contains(column_names, col.name))
            continue;

        ASTPtr column_identifier = make_intrusive<ASTIdentifier>(col.name);
        column_names.emplace_back(column_identifier->getColumnName());
        expression_list_ast->children.push_back(column_identifier);

        if (!reverse_flags.empty())
            reverse_flags.emplace_back(false);
    }

    return {expression_list_ast, std::move(column_names), std::move(reverse_flags)};
}

KeyDescription KeyDescription::getKeyFromAST(
    const ASTPtr & definition_ast,
    const ColumnsDescription & columns,
    const VirtualColumnsDescription & virtuals,
    const ContextPtr & context,
    const NamesAndTypesList & additional_columns,
    const std::optional<Names> & hint_columns,
    bool use_pre_26_9_modulo)
{
    KeyDescription result;
    result.use_pre_26_9_modulo = use_pre_26_9_modulo;
    result.definition_ast = definition_ast;
    result.additional_columns = additional_columns;
    auto key_expression_list = extractKeyExpressionList(definition_ast);
    checkExpressionDoesntContainSubqueries(*key_expression_list);
    checkExpressionDoesntContainMatchers(*key_expression_list);
    if (use_pre_26_9_modulo)
        key_expression_list = rewritePre2609Modulo(key_expression_list);

    std::tie(result.expression_list_ast, result.column_names, result.reverse_flags) = buildKeyColumns(key_expression_list, additional_columns);
    if (!result.reverse_flags.empty() && result.reverse_flags.size() != result.expression_list_ast->children.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "The size of reverse_flags ({}) does not match the size of KeyDescription {}",
            result.reverse_flags.size(), result.expression_list_ast->children.size());

    {
        /// INSERTs and merges compute the key in the time zone of background merges, so its `DateTime` types must have this
        /// time zone too: `KeyCondition` compares them with the types of the query to decide if it can use the key.
        SessionTimezoneBlockerInThread session_timezone_blocker;
        auto expr = result.expression_list_ast->clone();
        auto all_columns = VirtualColumnUtils::getColumnsWithVirtualsForAnalysis(columns, virtuals);
        /// Build the analyzer DAG once: `analyzeExpressionToActionsDAG` runs
        /// `buildSetInplace` for any `IN (subquery)` set, so calling it twice
        /// would execute the subquery twice and could pick up inconsistent rows.
        ///
        /// Subcolumns and virtual columns are legal in a key wherever the caller has put them into
        /// `columns` and `virtuals`, so by default a typo may be resolved to any of them; a caller
        /// that accepts less narrows the suggestions down.
        auto analyzed = analyzeExpressionToActionsAndSampleBlock(
            expr, all_columns, context, CompileExpressions::no, hint_columns);
        /// In expression we also need to store source columns
        result.expression = std::move(analyzed.expression);
        /// In sample block we use just key columns
        result.sample_block = std::move(analyzed.sample_block);
    }

    /// Reject wildcards / column matchers in key expressions: the Analyzer expands
    /// `*` or `COLUMNS(...)` into multiple columns, which would desync `column_names`
    /// (one per AST child) from `sample_block` (one per resolved output) and crash
    /// downstream code that indexes both arrays in lockstep.
    if (result.sample_block.columns() != result.column_names.size())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Key expression cannot contain wildcards or column matchers; "
            "got {} resolved column(s) for {} key element(s)",
            result.sample_block.columns(), result.column_names.size());

    for (size_t i = 0; i < result.sample_block.columns(); ++i)
    {
        result.data_types.emplace_back(result.sample_block.getByPosition(i).type);
        if (!result.data_types.back()->isComparable())
            throw Exception(ErrorCodes::DATA_TYPE_CANNOT_BE_USED_IN_KEY,
                            "Column {} with type {} is not allowed in key expression, it's not comparable",
                            backQuote(result.sample_block.getByPosition(i).name), result.data_types.back()->getName());

        auto check = [&](const IDataType & type)
        {
            if (isDynamic(type) || isVariant(type) || isObject(type))
                throw Exception(
                    ErrorCodes::DATA_TYPE_CANNOT_BE_USED_IN_KEY,
                    "Column with type Variant/Dynamic/JSON is not allowed in key expression. Consider using a subcolumn with a specific data "
                    "type instead (for example 'column.Int64' or 'json.some.path.:Int64' if its a JSON path subcolumn) or casting this column to a specific data type");
        };

        forEachInTypeTree(*result.data_types.back(), check);
    }

    return result;
}

ASTPtr KeyDescription::getOriginalExpressionList() const
{
    if (!expression_list_ast || reverse_flags.empty())
        return expression_list_ast;

    auto expr_list = make_intrusive<ASTExpressionList>();
    size_t size = expression_list_ast->children.size();
    for (size_t i = 0; i < size; ++i)
    {
        auto column_ast = make_intrusive<ASTStorageOrderByElement>();
        column_ast->children.push_back(expression_list_ast->children[i]);
        column_ast->direction = (!reverse_flags.empty() && reverse_flags[i]) ? -1 : 1;
        expr_list->children.push_back(std::move(column_ast));
    }

    return expr_list;
}

KeyDescription KeyDescription::getPrimaryKeyFromAST(
    const ASTPtr & definition_ast,
    const KeyDescription & sorting_key,
    const ColumnsDescription & columns,
    const VirtualColumnsDescription & virtuals,
    const ContextPtr & context)
{
    KeyDescription result = getKeyFromAST(definition_ast, columns, virtuals, context, {}, {}, sorting_key.use_pre_26_9_modulo);

    /// The primary key is a prefix of the sorting key (validated in MergeTreeData::checkProperties),
    /// so its per-column directions are the corresponding prefix of the sorting key's.
    if (!sorting_key.reverse_flags.empty())
        result.reverse_flags.assign(
            sorting_key.reverse_flags.begin(),
            sorting_key.reverse_flags.begin() + std::min(result.column_names.size(), sorting_key.reverse_flags.size()));

    return result;
}

KeyDescription KeyDescription::buildEmptyKey()
{
    KeyDescription result;
    result.expression_list_ast = make_intrusive<ASTExpressionList>();
    result.expression = std::make_shared<ExpressionActions>(ActionsDAG(), ExpressionActionsSettings{});
    return result;
}

void KeyDescription::checkNoAlias(const IAST * definition_ast, std::string_view clause)
{
    if (!definition_ast)
        return;

    if (const String alias = definition_ast->tryGetAlias(); !alias.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Alias '{}' is not allowed in {}", alias, clause);

    /// Aliases inside a subquery are local to it.
    if (definition_ast->as<ASTSubquery>())
        return;

    for (const auto & child : definition_ast->children)
        checkNoAlias(child.get(), clause);
}

KeyDescription KeyDescription::parse(
    const String & str,
    const ColumnsDescription & columns,
    const VirtualColumnsDescription & virtuals,
    const ContextPtr & context,
    bool allow_order)
{
    KeyDescription result;
    if (str.empty())
        return result;

    ParserStorageOrderByClause parser(allow_order);
    ASTPtr ast = parseQuery(parser, "(" + str + ")", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    FunctionNameNormalizer::visit(ast.get());

    /// The artificial "(" + str + ")" wrapping above causes the parser to mark
    /// the resulting expression as parenthesized when there is exactly one element.
    /// Strip that flag so the formatter does not produce spurious parentheses
    /// (e.g. `x` round-tripping as `(x)` in metadata comparisons).
    if (ast)
        ast->setParenthesized(false);

    return getKeyFromAST(ast, columns, virtuals, context);
}

}
