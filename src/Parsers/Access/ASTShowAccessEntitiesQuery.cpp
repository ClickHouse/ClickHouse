#include <Parsers/Access/ASTShowAccessEntitiesQuery.h>
#include <Parsers/Access/parseAccessEntityName.h>
#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <IO/Operators.h>
#include <fmt/format.h>


namespace DB
{

String ASTShowAccessEntitiesQuery::getKeyword() const
{
    if (current_quota)
        return "CURRENT QUOTA";
    if (current_roles)
        return "CURRENT ROLES";
    if (enabled_roles)
        return "ENABLED ROLES";
    return AccessEntityTypeInfo::get(type).plural_name;
}


String ASTShowAccessEntitiesQuery::getID(char) const
{
    return fmt::format("SHOW {} query", getKeyword());
}

void ASTShowAccessEntitiesQuery::formatQueryImpl(WriteBuffer & ostr, const FormatSettings &, FormatState &, FormatStateStacked) const
{
    ostr << "SHOW " << getKeyword();

    if (!short_name.empty())
    {
        /// A bare `NOT`, `LIKE` or `ILIKE` here would be parsed back as the start of the pattern suffix.
        if (equalsCaseInsensitive(short_name, "NOT") || equalsCaseInsensitive(short_name, "LIKE") || equalsCaseInsensitive(short_name, "ILIKE"))
            ostr << " " << backQuote(short_name);
        else
            ostr << " " << backQuoteAccessEntityNameIfNeed(short_name);
    }

    if (database_and_table_name)
    {
        const String & database = database_and_table_name->first;
        const String & table_name = database_and_table_name->second;
        ostr << " ON ";
        ostr << (database.empty() ? "" : backQuoteIfNeed(database) + ".");
        ostr << (table_name.empty() ? "*" : backQuoteIfNeed(table_name));
    }

    if (has_like)
    {
        ostr << (not_like ? " NOT" : "");
        ostr << (case_insensitive_like ? " ILIKE " : " LIKE ");
        ostr << quoteString(like);
    }
}


void ASTShowAccessEntitiesQuery::replaceEmptyDatabase(const String & current_database)
{
    if (database_and_table_name)
    {
        String & database = database_and_table_name->first;
        if (database.empty())
            database = current_database;
    }
}

}
