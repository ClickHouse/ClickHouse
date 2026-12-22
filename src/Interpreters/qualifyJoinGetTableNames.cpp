#include <Interpreters/qualifyJoinGetTableNames.h>

#include <Core/QualifiedTableName.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// Collects the aliases of one query scope. A nested query, including an operand of `UNION`, has its own scope: its aliases
/// are not visible here, so they must not hide a table name of this scope.
void collectScopeAliases(const IAST & ast, std::unordered_set<String> & aliases)
{
    if (String alias = ast.tryGetAlias(); !alias.empty())
        aliases.insert(std::move(alias));
    for (const auto & child : ast.children)
        if (child && !child->as<ASTSelectQuery>())
            collectScopeAliases(*child, aliases);
}

}

void qualifyJoinGetTableNames(
    IAST & ast,
    const String & database,
    const std::unordered_set<String> & scope_aliases,
    bool in_projection,
    std::string_view where)
{
    if (ast.as<ASTSelectQuery>())
    {
        /// The aliases of an enclosing query stay visible, `enable_global_with_statement` passes its `WITH` down.
        auto aliases = scope_aliases;
        collectScopeAliases(ast, aliases);
        for (const auto & child : ast.children)
            if (child)
                qualifyJoinGetTableNames(*child, database, aliases, in_projection, where);
        return;
    }

    if (const auto * lambda = ast.as<ASTFunction>(); lambda && lambda->name == "lambda")
    {
        /// A parameter of a lambda hides a table name in its body, as an alias does.
        auto names = scope_aliases;
        names.insert_range(RequiredSourceColumnsMatcher::extractNamesFromLambda(*lambda));
        qualifyJoinGetTableNames(*lambda->arguments->children[1], database, names, in_projection, where);
        return;
    }

    /// Not `functionIsJoinGet`: the name of a lambda can start with `joinGet`.
    if (auto * function = ast.as<ASTFunction>(); function && function->arguments
        && (function->name == "joinGet" || function->name == "joinGetOrNull") && !function->arguments->children.empty())
    {
        /// A lambda alias of that name hides the function.
        if (scope_aliases.contains(function->name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The function {} in {} has the name of an alias, rename the alias", function->name, where);

        auto & table_argument = function->arguments->children[0];
        auto throw_not_a_table_name = [&]
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The table argument of {} in {} must be a table name, not an expression, write the table name instead",
                function->name, where);
        };
        auto throw_alias = [&](const String & alias)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The table argument of {} in {} cannot be the alias or lambda parameter `{}`, write the table name instead",
                function->name, where, alias);
        };
        /// The other uses of the alias would read the qualified name.
        auto throw_aliased = [&]
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The table argument of {} in {} cannot have an alias, remove the alias", function->name, where);
        };

        if (const auto * identifier = table_argument->as<ASTIdentifier>())
        {
            /// A compound identifier is a qualified name unless it starts with an alias, and a parameterized name is only known when
            /// the query runs.
            if (!identifier->compound() && !identifier->isParam())
            {
                /// An alias of the same scope takes precedence over a table name, and its value can name a table in the
                /// current database of the evaluation, which is not known here.
                if (scope_aliases.contains(identifier->name()))
                    throw_alias(identifier->name());
                if (!identifier->tryGetAlias().empty())
                    throw_aliased();
                if (in_projection)
                    table_argument = make_intrusive<ASTLiteral>(QualifiedTableName{database, identifier->name()}.getFullName());
                else
                {
                    /// The qualified name would be read as an element of an alias named like the database.
                    if (scope_aliases.contains(database))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The table argument of {} in {} cannot be qualified with the current database `{}`, an alias or lambda "
                            "parameter of that name hides it, rename it", function->name, where, database);
                    table_argument = make_intrusive<ASTIdentifier>(std::vector<String>{database, identifier->name()});
                }
            }
            else if (in_projection && identifier->isParam())
                throw_not_a_table_name();
            else if (in_projection && scope_aliases.contains(identifier->name_parts.front()))
                throw_alias(identifier->name_parts.front());
        }
        else if (auto * literal = table_argument->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
        {
            auto qualified_table_name = QualifiedTableName::tryParseFromString(literal->value.safeGet<String>());
            if (qualified_table_name && qualified_table_name->database.empty())
            {
                if (!literal->tryGetAlias().empty())
                    throw_aliased();
                qualified_table_name->database = database;
                literal->value = qualified_table_name->getFullName();
            }
        }
        else if (in_projection && !table_argument->as<ASTLiteral>())
            throw_not_a_table_name();
    }

    for (const auto & child : ast.children)
        if (child)
            qualifyJoinGetTableNames(*child, database, scope_aliases, in_projection, where);
}

void qualifyJoinGetTableNamesInProjection(IAST & projection_query, const String & database)
{
    std::unordered_set<String> aliases;
    collectScopeAliases(projection_query, aliases);
    qualifyJoinGetTableNames(projection_query, database, aliases, /*in_projection=*/ true, "a projection");
}

}
