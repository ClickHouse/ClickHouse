#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/RenameColumnVisitor.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/ColumnsDescription.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>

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
                    argument = scope->find(identifier->name_parts.front().spelling);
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
            if (identifier.name_parts[0].spelling != column_name)
                return;
            auto name_parts = identifier.name_parts;
            name_parts[0] = IdentifierPart{rename_to};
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

void renameColumnInStoredExpression(ASTPtr & ast, RenameColumnData & data)
{
    /// The visitor replaces only identifiers with identifiers, so the names are the same ones, in the same order.
    const auto arguments_before = getLambdaArgumentsOfNames(*ast);
    RenameColumnVisitor(data).visit(ast);
    const auto arguments_after = getLambdaArgumentsOfNames(*ast);

    if (arguments_before != arguments_after)
        throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
            "Cannot rename column {} to {}: a lambda in an expression of the table has an argument with one of these names, "
            "and the rename changes what a name inside the lambda refers to. The expression would become {}",
            backQuote(data.column_name), backQuote(data.rename_to), ast->formatForErrorMessage());
}

}
