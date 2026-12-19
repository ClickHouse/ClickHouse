#pragma once

#include <Core/Types_fwd.h>
#include <Access/Common/AccessRightsElement.h>
#include <Parsers/IAST.h>
#include <Parsers/Access/ASTUserNameWithHost.h>


namespace DB
{

/// Represents a set of users/roles like
/// {user_name | role_name | CURRENT_USER | ALL | NONE} [,...]
/// [EXCEPT {user_name | role_name | CURRENT_USER | ALL | NONE} [,...]]
class ASTRolesOrUsersSet : public IAST
{
public:
    bool all = false;
    boost::intrusive_ptr<const ASTUserNamesWithHost> names;
    bool current_user = false;
    boost::intrusive_ptr<const ASTUserNamesWithHost> except_names;
    bool except_current_user = false;

    bool allow_users = true;      /// whether this set can contain names of users
    bool allow_roles = true;      /// whether this set can contain names of roles
    bool id_mode = false;         /// whether this set keep UUIDs instead of names
    bool use_keyword_any = false; /// whether the keyword ANY should be used instead of the keyword ALL
    bool quote_default = false;   /// whether a name `DEFAULT` must stay quoted: `SET ROLE DEFAULT` is a keyword

    bool empty() const { return (!names || names->children.empty()) && !current_user && !all; }
    bool hasQueryParameters() const
    {
        return (names && names->hasQueryParameters())
            || (except_names && except_names->hasQueryParameters());
    }
    void replaceCurrentUserTag(const String & current_user_name);
    AccessRightsElements collectRequiredGrants(AccessType access_type) const;

    String getID(char) const override { return "RolesOrUsersSet"; }
    MutableASTPtr clone() const override;
    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;
};

}
