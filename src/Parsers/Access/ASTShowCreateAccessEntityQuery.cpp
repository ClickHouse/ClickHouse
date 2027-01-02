#include <Parsers/Access/ASTShowCreateAccessEntityQuery.h>
#include <Parsers/updateTreeHashField.h>
#include <Parsers/Access/ASTRowPolicyName.h>
#include <Parsers/Access/parseAccessEntityName.h>
#include <Common/SipHash.h>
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


void ASTShowCreateAccessEntityQuery::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    ASTQueryWithOutput::updateTreeHashImpl(hash_state, ignore_aliases);
    /// Fold the semantic fields kept outside `children`. See the header comment for why the
    /// rewrite-rule matcher needs this. Each field is produced by the formatter, so it survives the
    /// format -> parse round-trip that the debug-build AST consistency check requires.
    hash_state.update(names.size());
    for (const auto & name : names)
        updateTreeHashField(hash_state, name);
    hash_state.update(row_policy_names != nullptr);
    if (row_policy_names)
        row_policy_names->updateTreeHash(hash_state, ignore_aliases);
    updateTreeHashField(hash_state, short_name);
    hash_state.update(database_and_table_name.has_value());
    if (database_and_table_name)
    {
        updateTreeHashField(hash_state, database_and_table_name->first);
        updateTreeHashField(hash_state, database_and_table_name->second);
    }
}


ASTPtr ASTShowCreateAccessEntityQuery::clone() const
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
        row_policy_names->replaceEmptyDatabase(current_database);

    if (database_and_table_name)
    {
        String & database = database_and_table_name->first;
        if (database.empty())
            database = current_database;
    }
}

}
