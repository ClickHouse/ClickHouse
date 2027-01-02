#include <Parsers/Access/ASTGrantQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <IO/Operators.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{
    void formatCurrentGrantsElements(const AccessRightsElements & elements, WriteBuffer & ostr, const IAST::FormatSettings &)
    {
        ostr << "(";
        elements.formatElementsWithoutOptions(ostr);
        ostr << ")";
    }
}


String ASTGrantQuery::getID(char) const
{
    return "GrantQuery";
}


MutableASTPtr ASTGrantQuery::clone() const
{
    auto res = make_intrusive<ASTGrantQuery>(*this);
    res->children.clear();

    if (roles)
    {
        res->roles = boost::static_pointer_cast<ASTRolesOrUsersSet>(roles->clone());
        if (res->roles->hasQueryParameters())
            res->children.push_back(res->roles);
    }

    if (grantees)
    {
        res->grantees = boost::static_pointer_cast<ASTRolesOrUsersSet>(grantees->clone());
        if (res->grantees->hasQueryParameters())
            res->children.push_back(res->grantees);
    }

    return res;
}


void ASTGrantQuery::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const
{
    ostr << (attach_mode ? "ATTACH " : "")
                  << (is_revoke ? "REVOKE" : "GRANT")
                 ;

    if (!access_rights_elements.sameOptions())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Elements of an ASTGrantQuery are expected to have the same options");
    if (!access_rights_elements.empty() &&  access_rights_elements[0].is_partial_revoke && !is_revoke)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A partial revoke should be revoked, not granted");
    bool grant_option = !access_rights_elements.empty() && access_rights_elements[0].grant_option;

    formatOnCluster(ostr, settings);

    if (is_revoke)
    {
        if (grant_option)
            ostr << " GRANT OPTION FOR";
        else if (admin_option)
            ostr << " ADMIN OPTION FOR";
    }

    ostr << " ";
    if (roles)
    {
        roles->format(ostr, settings);
        if (!access_rights_elements.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "ASTGrantQuery can contain either roles or access rights elements "
                            "to grant or revoke, not both of them");
    }
    else if (current_grants)
    {
        ostr << "CURRENT GRANTS";
        formatCurrentGrantsElements(access_rights_elements, ostr, settings);
    }
    else
    {
        access_rights_elements.formatElementsWithoutOptions(ostr);
    }

    ostr << (is_revoke ? " FROM " : " TO ")
                 ;
    grantees->format(ostr, settings);

    if (!is_revoke)
    {
        if (grant_option)
            ostr << " WITH GRANT OPTION";
        else if (admin_option)
            ostr << " WITH ADMIN OPTION";

        if (replace_access || replace_granted_roles)
            ostr << " WITH REPLACE OPTION";
    }
}


void ASTGrantQuery::replaceEmptyDatabase(const String & current_database)
{
    access_rights_elements.replaceEmptyDatabase(current_database);
}


void ASTGrantQuery::replaceCurrentUserTag(const String & current_user_name)
{
    if (grantees)
        mutableChild(grantees).replaceCurrentUserTag(current_user_name);
}

void ASTGrantQuery::forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f)
{
    forTypedPointerToChild(f, roles);
    forTypedPointerToChild(f, grantees);
}

}
