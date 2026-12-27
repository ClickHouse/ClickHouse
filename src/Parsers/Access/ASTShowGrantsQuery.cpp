#include <Parsers/Access/ASTShowGrantsQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <IO/Operators.h>


namespace DB
{
String ASTShowGrantsQuery::getID(char) const
{
    return "ShowGrantsQuery";
}


MutableASTPtr ASTShowGrantsQuery::clone() const
{
    auto res = make_intrusive<ASTShowGrantsQuery>(*this);
    res->children.clear();

    if (for_roles)
        res->for_roles = boost::static_pointer_cast<ASTRolesOrUsersSet>(for_roles->clone());

    cloneOutputOptions(*res);
    return res;
}


void ASTShowGrantsQuery::formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const
{
    ostr << "SHOW GRANTS"
                 ;

    if (for_roles->current_user && !for_roles->all && (!for_roles->names || for_roles->names->children.empty())
        && (!for_roles->except_names || for_roles->except_names->children.empty()) && !for_roles->except_current_user)
    {
    }
    else
    {
        ostr << " FOR "
                     ;
        for_roles->format(ostr, settings);
    }

    if (with_implicit)
    {
        ostr << " WITH IMPLICIT"
                     ;
    }

    if (final)
    {
        ostr << " FINAL"
                     ;
    }
}
}
