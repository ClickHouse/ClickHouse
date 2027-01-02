#include <Parsers/Access/ASTCheckGrantQuery.h>

#include <IO/Operators.h>


namespace DB
{

String ASTCheckGrantQuery::getID(char) const
{
    return "CheckGrantQuery";
}


MutableASTPtr ASTCheckGrantQuery::clone() const
{
    auto res = make_intrusive<ASTCheckGrantQuery>(*this);

    return res;
}


void ASTCheckGrantQuery::formatImpl(WriteBuffer & ostr, const FormatSettings &, FormatState &, FormatStateStacked) const
{
    ostr << "CHECK GRANT ";
    access_rights_elements.formatElementsWithoutOptions(ostr);
}


void ASTCheckGrantQuery::replaceEmptyDatabase(const String & current_database)
{
    access_rights_elements.replaceEmptyDatabase(current_database);
}

}
