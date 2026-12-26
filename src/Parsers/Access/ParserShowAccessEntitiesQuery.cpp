#include <Parsers/Access/ParserShowAccessEntitiesQuery.h>
#include <Parsers/Access/ASTShowAccessEntitiesQuery.h>
#include <Parsers/Access/parseAccessEntityName.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Parsers/parseIdentifierOrStringLiteral.h>
#include <base/range.h>


namespace DB
{
namespace
{
    bool parseEntityType(IParserBase::Pos & pos, Expected & expected, AccessEntityType & type)
    {
        for (auto i : collections::range(AccessEntityType::MAX))
        {
            const auto & type_info = AccessEntityTypeInfo::get(i);
            if (ParserKeyword::createDeprecated(type_info.plural_name).ignore(pos, expected)
                || (!type_info.plural_alias.empty() && ParserKeyword::createDeprecated(type_info.plural_alias).ignore(pos, expected)))
            {
                type = i;
                return true;
            }
        }
        return false;
    }

    bool parseOnDBAndTableName(IParserBase::Pos & pos, Expected & expected, String & database, String & table, bool & wildcard, bool & default_database)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            if (!ParserKeyword{Keyword::ON}.ignore(pos, expected)
                || !parseDatabaseAndTableNameOrAsterisks(pos, expected, database, table, wildcard, default_database))
                return false;

            /// A prefix wildcard like `db*.*` or `table*` cannot be represented by the
            /// (database, table) pair this query type carries; reject it explicitly
            /// instead of silently narrowing it to the non-wildcard form.
            return !wildcard;
        });
    }

    struct LikeClause
    {
        bool has_like = false;
        String pattern;
        bool not_like = false;
        bool case_insensitive = false;
    };

    /// Parses `[NOT] [I]LIKE 'pattern'`. Leaves `pos` unchanged on failure.
    bool parseLikeClause(IParserBase::Pos & pos, Expected & expected, LikeClause & clause)
    {
        return IParserBase::wrapParseImpl(pos, [&]
        {
            LikeClause res;
            if (ParserKeyword{Keyword::NOT}.ignore(pos, expected))
                res.not_like = true;

            if (ParserKeyword{Keyword::ILIKE}.ignore(pos, expected))
                res.case_insensitive = true;
            else if (!ParserKeyword{Keyword::LIKE}.ignore(pos, expected))
                return false;

            ASTPtr like_ast;
            if (!ParserStringLiteral{}.parse(pos, like_ast, expected))
                return false;

            res.has_like = true;
            res.pattern = like_ast->as<ASTLiteral &>().value.safeGet<String>();
            clause = std::move(res);
            return true;
        });
    }
}


bool ParserShowAccessEntitiesQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (!ParserKeyword{Keyword::SHOW}.ignore(pos, expected))
        return false;

    AccessEntityType type = {};
    bool all = false;
    bool current_quota = false;
    bool current_roles = false;
    bool enabled_roles = false;

    if (parseEntityType(pos, expected, type))
    {
        all = true;
    }
    else if (ParserKeyword{Keyword::CURRENT_ROLES}.ignore(pos, expected))
    {
        type = AccessEntityType::ROLE;
        current_roles = true;
    }
    else if (ParserKeyword{Keyword::ENABLED_ROLES}.ignore(pos, expected))
    {
        type = AccessEntityType::ROLE;
        enabled_roles = true;
    }
    else if (ParserKeyword{Keyword::CURRENT_QUOTA}.ignore(pos, expected) || ParserKeyword{Keyword::QUOTA}.ignore(pos, expected))
    {
        type = AccessEntityType::QUOTA;
        current_quota = true;
    }
    else
        return false;

    String short_name;
    std::optional<std::pair<String, String>> database_and_table_name;
    LikeClause like_clause;
    if (type == AccessEntityType::ROW_POLICY || type == AccessEntityType::MASKING_POLICY)
    {
        String database;
        String table_name;
        bool wildcard = false;
        bool default_database = false;
        if (parseOnDBAndTableName(pos, expected, database, table_name, wildcard, default_database))
        {
            if (database.empty() && !default_database)
                all = true;
            else
                database_and_table_name.emplace(database, table_name);
        }
        else if (parseLikeClause(pos, expected, like_clause))
        {
            /// The pattern suffix must be recognized before the optional policy name,
            /// otherwise `LIKE`, `ILIKE` or `NOT` would be consumed as a policy name.
            /// A policy with such a name can still be referred to by a quoted identifier.
            all = true;
        }
        else if (!atQueryOutputTail(pos, expected) && parseIdentifierOrStringLiteral(pos, expected, short_name))
        {
        }
        else
            all = true;
    }

    /// `SHOW [CURRENT] QUOTA` reads quota consumption rather than a list of entity names, so it does not support the pattern suffix.
    if (!like_clause.has_like && !current_quota)
        parseLikeClause(pos, expected, like_clause);

    auto query = make_intrusive<ASTShowAccessEntitiesQuery>();
    node = query;

    query->type = type;
    query->all = all;
    query->current_quota = current_quota;
    query->current_roles = current_roles;
    query->enabled_roles = enabled_roles;
    query->short_name = std::move(short_name);
    query->database_and_table_name = std::move(database_and_table_name);
    query->has_like = like_clause.has_like;
    query->like = std::move(like_clause.pattern);
    query->not_like = like_clause.not_like;
    query->case_insensitive_like = like_clause.case_insensitive;

    return true;
}
}
