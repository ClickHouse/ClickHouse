#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/RenameColumnVisitor.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>
#include <Storages/ColumnsDescription.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>

#include <algorithm>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
}

namespace
{

/// An argument of a lambda of an expression: the number of the lambda in the order of the traversal of the expression, and
/// the number of the argument in the lambda.
struct LambdaArgument
{
    size_t lambda = 0;
    size_t argument = 0;

    bool operator==(const LambdaArgument &) const = default;
};

/// For every name of an expression, in the order of the traversal: the argument of a lambda that the name refers to, if any.
using LambdaArgumentsOfNames = VectorWithMemoryTracking<std::optional<LambdaArgument>>;

struct LambdaScope
{
    size_t lambda = 0;
    /// The arguments as they are declared: the arguments of the `tuple` function, which is the first argument of `lambda`.
    const ASTs * arguments = nullptr;

    [[nodiscard]] std::optional<LambdaArgument> find(const String & name) const
    {
        for (size_t i = 0; i < arguments->size(); ++i)
        {
            const auto * argument = (*arguments)[i]->as<ASTIdentifier>();
            if (argument && argument->name() == name)
                return LambdaArgument{lambda, i};
        }
        return {};
    }
};

struct LambdaArgumentsOfNamesCollector
{
    /// The lambdas around the node that is visited, the innermost one is the last.
    VectorWithMemoryTracking<LambdaScope> scopes;
    size_t lambdas = 0;
    LambdaArgumentsOfNames result;

    void visit(const IAST & node)
    {
        checkStackSize();

        if (const auto * identifier = node.as<ASTIdentifier>())
        {
            std::optional<LambdaArgument> argument;
            for (auto scope = scopes.rbegin(); scope != scopes.rend() && !argument; ++scope)
            {
                argument = scope->find(identifier->name());
                /// `x.y` is an element of the argument `x` inside a lambda with this argument.
                if (!argument && identifier->compound())
                    argument = scope->find(identifier->name_parts.front());
            }

            result.push_back(argument);
            return;
        }

        if (const auto * function = node.as<ASTFunction>(); function && isASTLambdaFunction(*function))
        {
            /// `isASTLambdaFunction` has established that the first argument is a `tuple` function with arguments.
            LambdaScope scope{lambdas, &function->arguments->children[0]->as<ASTFunction &>().arguments->children};
            ++lambdas;

            /// The declared arguments are names too: two arguments of a lambda must not get the same name.
            for (const auto & argument : *scope.arguments)
            {
                if (const auto * identifier = argument->as<ASTIdentifier>())
                    result.push_back(scope.find(identifier->name()));
            }

            scopes.push_back(scope);
            visit(*function->arguments->children[1]);
            scopes.pop_back();
            return;
        }

        for (const auto & child : node.children)
            visit(*child);
    }
};

LambdaArgumentsOfNames getLambdaArgumentsOfNames(const IAST & expression)
{
    LambdaArgumentsOfNamesCollector collector;
    collector.visit(expression);
    return std::move(collector.result);
}

/// Whether `name` can refer to the alias: `name` or a part of it before a dot is the alias (`x.y.z` can be the field `y.z`
/// of the alias `x`, or `z` of `x.y`).
bool canReferToAlias(const String & name, const String & alias)
{
    return !alias.empty() && name.starts_with(alias) && (name.size() == alias.size() || name[alias.size()] == '.');
}

/// A subquery resolves its names against its own tables, so a name in it is never the column. Neither is, in a TTL, the
/// name of a table.
void collectSubqueryHashes(const IAST & ast, bool is_ttl, VectorWithMemoryTracking<IASTHash> & hashes)
{
    checkStackSize();
    if (ast.as<ASTSubquery>())
    {
        hashes.push_back(ast.getTreeHash(/*ignore_aliases=*/ false));
        return;
    }

    if (const auto * function = ast.as<ASTFunction>(); is_ttl && function)
    {
        const auto * table_argument = getTableArgumentOfFunctionInTTL(*function);
        if (table_argument && table_argument->as<ASTIdentifier>())
            hashes.push_back(table_argument->getTreeHash(/*ignore_aliases=*/ false));
    }

    for (const auto & child : ast.children)
        collectSubqueryHashes(*child, is_ttl, hashes);
}

VectorWithMemoryTracking<IASTHash> getSubqueryHashes(const IAST & ast, bool is_ttl)
{
    VectorWithMemoryTracking<IASTHash> hashes;
    collectSubqueryHashes(ast, is_ttl, hashes);
    return hashes;
}

/// Whether the expression has an alias that the old or the new name of the column can refer to. Aliases inside subqueries
/// are not counted.
bool hasAliasOfRename(const IAST & ast, const RenameColumnData & data)
{
    checkStackSize();
    const auto alias = ast.tryGetAlias();
    if (canReferToAlias(data.column_name, alias) || canReferToAlias(data.rename_to, alias))
        return true;
    if (ast.as<ASTSubquery>())
        return false;
    return std::ranges::any_of(ast.children, [&](const auto & child) { return hasAliasOfRename(*child, data); });
}

[[noreturn]] void throwAliasOfRename(const RenameColumnData & data, const String & alias_in, const String & renamed, const IAST & ast)
{
    throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
        "Cannot rename column {} to {}: {} has an alias with one of these names, so after the rename a name can refer to the "
        "alias instead of the column, or the other way around. {} would become {}. Rename the column to another name, or "
        "change the expression first",
        backQuote(data.column_name), backQuote(data.rename_to), alias_in, renamed, ast.formatForErrorMessage());
}

}

/// `MarkTableIdentifiersVisitor` makes these arguments table names (`x IN t` is `x IN (SELECT * FROM t)`).
const IAST * getTableArgumentOfFunctionInTTL(const ASTFunction & function)
{
    if (!function.arguments)
        return nullptr;

    std::optional<size_t> position;
    if (functionIsInOrGlobalInOperator(function.name))
        position = 1;
    else if (functionIsJoinGet(function.name) || functionIsDictGet(function.name))
        position = 0;

    const auto & arguments = function.arguments->children;
    return position && *position < arguments.size() ? arguments[*position].get() : nullptr;
}

void RenameColumnData::visit(ASTIdentifier & identifier, ASTPtr & ast) const
{
    // TODO(ilezhankin): make proper rename
    std::optional<String> identifier_column_name = IdentifierSemantic::getColumnName(identifier);
    if (!identifier_column_name)
        return;

    if (identifier_column_name == column_name)
    {
        identifier.setShortName(rename_to);
    }
    else if (rename_subcolumns && identifier_column_name->starts_with(column_name + "."))
    {
        /// `column_name.x` (written as a compound identifier, or as one part as the key expressions built from the metadata
        /// of a data lake are written) is a subcolumn unless the table has a physical column with this name, such as
        /// `MergeTree` with `share_nested_offsets = 0`, or a subcolumn of such a column.
        if (columns && columns->hasColumnOrSubcolumn(GetColumnsOptions::All, *identifier_column_name))
            return;

        if (identifier.compound())
        {
            if (identifier.name_parts[0] != column_name)
                return;
            auto name_parts = identifier.name_parts;
            name_parts[0] = rename_to;
            auto renamed = make_intrusive<ASTIdentifier>(std::move(name_parts));
            renamed->setAlias(identifier.tryGetAlias());
            ast = std::move(renamed);
        }
        else
        {
            identifier.setShortName(rename_to + identifier_column_name->substr(column_name.size()));
        }
    }
}

void RenameColumnData::visit(ASTAssignment & assignment) const
{
    if (assignment.column_name == column_name)
        assignment.column_name = rename_to;
}

void RenameColumnMatcher::visit(ASTPtr & ast, Data & data)
{
    if (auto * identifier = ast->as<ASTIdentifier>())
        data.visit(*identifier, ast);
    else if (auto * assignment = ast->as<ASTAssignment>())
        data.visit(*assignment);
}

void renameColumnInStoredExpression(ASTPtr & ast, RenameColumnData & data, bool is_ttl)
{
    /// The visitor replaces only identifiers with identifiers, so the names are the same ones, in the same order.
    const auto arguments_before = getLambdaArgumentsOfNames(*ast);
    const auto hash_before = ast->getTreeHash(/*ignore_aliases=*/ false);
    const auto subqueries_before = getSubqueryHashes(*ast, is_ttl);
    RenameColumnVisitor(data).visit(ast);
    const auto arguments_after = getLambdaArgumentsOfNames(*ast);

    if (arguments_before != arguments_after)
        throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
            "Cannot rename column {} to {}: a lambda in an expression of the table has an argument with one of these names, "
            "and the rename changes what a name inside the lambda refers to. The expression would become {}",
            backQuote(data.column_name), backQuote(data.rename_to), ast->formatForErrorMessage());

    if (getSubqueryHashes(*ast, is_ttl) != subqueries_before)
        throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
            "Cannot rename column {} to {}: in an expression of the table, the name {} is in a subquery or is the name of a "
            "table or dictionary, so it does not refer to the column. The expression would become {}",
            backQuote(data.column_name), backQuote(data.rename_to), backQuote(data.column_name), ast->formatForErrorMessage());

    if (ast->getTreeHash(/*ignore_aliases=*/ false) != hash_before && hasAliasOfRename(*ast, data))
        throwAliasOfRename(data, "an expression of the table", "The expression", *ast);
}

void renameColumnInColumnDefaults(ColumnsDescription & columns, RenameColumnData & data, bool check, bool skip_aliases)
{
    std::optional<String> column_with_alias;
    std::optional<String> column_with_renamed_default;
    ASTPtr renamed_default;
    for (const auto & column : columns)
    {
        columns.modify(column.name, [&](ColumnDescription & column_to_modify)
        {
            auto & expression = column_to_modify.default_desc.expression;
            if (!expression)
                return;
            if (skip_aliases && column_to_modify.default_desc.kind == ColumnDefaultKind::Alias)
                return;
            if (!check)
            {
                RenameColumnVisitor(data).visit(expression);
                return;
            }

            const auto hash_before = expression->getTreeHash(/*ignore_aliases=*/ false);
            renameColumnInStoredExpression(expression, data);
            if (!renamed_default && expression->getTreeHash(/*ignore_aliases=*/ false) != hash_before)
            {
                renamed_default = expression;
                column_with_renamed_default = column_to_modify.name;
            }
            if (!column_with_alias && hasAliasOfRename(*expression, data))
                column_with_alias = column_to_modify.name;
        });
    }

    if (renamed_default && column_with_alias)
        throwAliasOfRename(data, fmt::format("the default of column {}", backQuote(*column_with_alias)),
            fmt::format("The default of column {}", backQuote(*column_with_renamed_default)), *renamed_default);
}

}
