#include <Access/Common/AccessRightsElement.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <IO/Operators.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/Access/ASTUserNameWithHost.h>
#include <unordered_set>


namespace DB
{
namespace
{
    /// `ParserRolesOrUsersSet` reads these bare words as keywords, so a role or user with such a name must stay quoted.
    /// `DEFAULT` only where the set says so (`quote_default`), so the user `default` is not quoted everywhere.
    bool isRolesOrUsersSetKeyword(std::string_view name, bool quote_default)
    {
        for (std::string_view keyword : {"NONE", "ALL", "ANY", "EXCEPT", "CURRENT_USER", "CURRENTUSER"})
            if (equalsCaseInsensitive(name, keyword))
                return true;
        return quote_default && equalsCaseInsensitive(name, "DEFAULT");
    }

    void formatNameOrID(const ASTUserNameWithHost & name, bool is_id, bool quote_default, WriteBuffer & ostr, const IAST::FormatSettings & settings)
    {
        if (is_id)
            ostr << "ID(" << quoteString(name.toString()) << ")";
        /// Before the query parameter case: a parameter that was substituted (`{target:Identifier}` bound to `NONE`)
        /// would otherwise be formatted bare, and the query sent to the other hosts would read it as the keyword.
        /// A parameter that is not substituted yet keeps its placeholder, which is not a keyword. The user name is checked
        /// without the host, and the whole `name@host` is quoted, because a bare keyword would end the list before `@`.
        else if (isRolesOrUsersSetKeyword(name.getBaseName(), quote_default))
            ostr << backQuote(name.toString());
        else if (name.usernameWasQueryParameter())
            name.format(ostr, settings);
        else
            ostr << backQuoteIfNeed(name.toString());
    }
}

void ASTRolesOrUsersSet::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
    /// Fold the semantic fields kept outside `children`. See the header comment. Each field is
    /// produced by the formatter, so it survives the format -> parse round-trip that the debug-build
    /// AST consistency check requires.
    /// The formatter writes an empty set as `NONE` and nothing else, and with `ALL` it writes neither the names nor
    /// `CURRENT_USER`. Fold only what it writes, otherwise `ALL, CURRENT_USER` would not survive the round-trip.
    const bool is_empty = empty();
    hash_state.update(is_empty);
    if (is_empty)
        return;

    /// `id_mode` switches the names between bare names and `ID('uuid')`. The parser takes it from
    /// the statement it parses, so it is the same after the round-trip.
    hash_state.update(id_mode);

    /// `formatNameOrID` writes a plain name with `backQuoteIfNeed`, so `'u'` (a string literal) is
    /// parsed back as `u` (an identifier): fold the names as they are formatted, not their subtrees.
    /// An absent list and an empty one are formatted the same way.
    auto update_hash_with_names = [&](const ASTUserNamesWithHostPtr & list)
    {
        const size_t size = list ? list->size() : 0;
        hash_state.update(size);
        if (!size)
            return;
        for (const auto & name : *list)
            name->as<const ASTUserNameWithHost &>().updateTreeHashOfFormattedName(hash_state, ignore_aliases);
    };

    hash_state.update(all);
    if (!all)
    {
        hash_state.update(current_user);
        update_hash_with_names(names);
    }

    hash_state.update(except_current_user);
    update_hash_with_names(except_names);
}

void ASTRolesOrUsersSet::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const
{
    if (empty())
    {
        ostr << "NONE";
        return;
    }

    bool need_comma = false;

    if (all)
    {
        if (std::exchange(need_comma, true))
            ostr << ", ";
        ostr << (use_keyword_any ? "ANY" : "ALL")
                     ;
    }
    else
    {
        if (names)
        {
            for (const auto & name : *names)
            {
                if (std::exchange(need_comma, true))
                    ostr << ", ";
                formatNameOrID(name->as<const ASTUserNameWithHost &>(), id_mode, quote_default, ostr, settings);
            }
        }

        if (current_user)
        {
            if (std::exchange(need_comma, true))
                ostr << ", ";
            ostr << "CURRENT_USER";
        }
    }

    if (except_current_user || (except_names && !except_names->children.empty()))
    {
        ostr << " EXCEPT ";
        need_comma = false;

        if (except_names)
        {
            for (const auto & name : *except_names)
            {
                if (std::exchange(need_comma, true))
                    ostr << ", ";
                formatNameOrID(name->as<const ASTUserNameWithHost &>(), id_mode, quote_default, ostr, settings);
            }
        }

        if (except_current_user)
        {
            if (std::exchange(need_comma, true))
                ostr << ", ";
            ostr << "CURRENT_USER";
        }
    }
}


void ASTRolesOrUsersSet::replaceCurrentUserTag(const String & current_user_name)
{
    if (current_user)
    {
        if (!names)
        {
            names = make_intrusive<ASTUserNamesWithHost>();
        }
        names->children.push_back(make_intrusive<ASTUserNameWithHost>(current_user_name));
        current_user = false;
    }

    if (except_current_user)
    {
        if (!except_names)
        {
            except_names = make_intrusive<ASTUserNamesWithHost>();
        }
        except_names->children.push_back(make_intrusive<ASTUserNameWithHost>(current_user_name));
        except_current_user = false;
    }
}


AccessRightsElements ASTRolesOrUsersSet::collectRequiredGrants(AccessType access_type) const
{
    AccessRightsElements res;
    const Strings except_all = except_names ? except_names->toStrings() : Strings{};
    std::unordered_set except(except_all.begin(), except_all.end());
    const Strings all_names = names ? names->toStrings() : Strings{};
    for (const auto & name : all_names)
    {
        if (except.contains(name))
            continue;

        res.push_back(AccessRightsElement(access_type, name));
    }

    if (all)
        res.push_back(AccessRightsElement(access_type));

    return res;
}


ASTPtr ASTRolesOrUsersSet::clone() const
{
    auto res = make_intrusive<ASTRolesOrUsersSet>(*this);

    res->children.clear();

    if (names)
    {
        res->names = boost::static_pointer_cast<ASTUserNamesWithHost>(names->clone());
        if (res->names->hasQueryParameters())
            res->children.push_back(res->names);
    }

    if (except_names)
    {
        res->except_names = boost::static_pointer_cast<ASTUserNamesWithHost>(except_names->clone());
        if (res->except_names->hasQueryParameters())
            res->children.push_back(res->except_names);
    }

    return res;
}


}
