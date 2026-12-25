#include <Parsers/Access/ASTShowCreateAccessEntityQuery.h>
#include <Parsers/Access/ASTRowPolicyName.h>
#include <Parsers/Access/parseAccessEntityName.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <IO/Operators.h>


namespace DB
{
namespace
{
    /// `ParserShowCreateAccessEntityQuery` reads these bare words as the current user or quota, so such a name must stay quoted.
    bool isCurrentEntityKeyword(AccessEntityType type, std::string_view name)
    {
        if (type == AccessEntityType::USER)
            return equalsCaseInsensitive(name, "CURRENT_USER") || equalsCaseInsensitive(name, "CURRENTUSER");
        if (type == AccessEntityType::QUOTA)
            return equalsCaseInsensitive(name, "CURRENT");
        return false;
    }

    void formatNames(const Strings & names, AccessEntityType type, WriteBuffer & ostr)
    {
        bool need_comma = false;
        for (const auto & name : names)
        {
            if (std::exchange(need_comma, true))
                ostr << ',';
            if (isCurrentEntityKeyword(type, name))
                ostr << ' ' << backQuote(name);
            else
                ostr << ' ' << backQuoteAccessEntityNameIfNeed(name);
        }
    }
}


String ASTShowCreateAccessEntityQuery::getKeyword() const
{
    size_t total_count = (names.size()) + (row_policy_names ? row_policy_names->size() : 0) + current_user + current_quota;
    bool multiple = (total_count != 1) || all || !short_name.empty() || database_and_table_name;
    const auto & type_info = AccessEntityTypeInfo::get(type);
    return multiple ? type_info.plural_name : type_info.name;
}


String ASTShowCreateAccessEntityQuery::getID(char) const
{
    return String("SHOW CREATE ") + getKeyword() + " query";
}


MutableASTPtr ASTShowCreateAccessEntityQuery::clone() const
{
    auto res = make_intrusive<ASTShowCreateAccessEntityQuery>(*this);
    res->children.clear();

    if (row_policy_names)
        res->row_policy_names = boost::static_pointer_cast<ASTRowPolicyNames>(row_policy_names->clone());

    cloneOutputOptions(*res);
    return res;
}


void ASTShowCreateAccessEntityQuery::formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const
{
    ostr << "SHOW CREATE " << getKeyword();

    if (!names.empty())
        formatNames(names, type, ostr);

    if (row_policy_names)
    {
        ostr << " ";
        row_policy_names->format(ostr, settings);
    }

    if (!short_name.empty())
        ostr << " " << backQuoteAccessEntityNameIfNeed(short_name);

    if (database_and_table_name)
    {
        const String & database = database_and_table_name->first;
        const String & table_name = database_and_table_name->second;
        ostr << " ON ";
        ostr << (database.empty() ? "" : backQuoteIfNeed(database) + ".");
        ostr << (table_name.empty() ? "*" : backQuoteIfNeed(table_name));
    }
}


void ASTShowCreateAccessEntityQuery::replaceEmptyDatabase(const String & current_database)
{
    if (row_policy_names)
        mutableChild(row_policy_names).replaceEmptyDatabase(current_database);

    if (database_and_table_name)
    {
        String & database = database_and_table_name->first;
        if (database.empty())
            database = current_database;
    }
}

}
