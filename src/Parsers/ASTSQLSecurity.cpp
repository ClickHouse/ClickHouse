
#include <Parsers/ASTSQLSecurity.h>
#include <IO/Operators.h>
#include <Poco/String.h>

namespace DB
{

void ASTSQLSecurity::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    if (!type)
        return;

    if (definer || is_definer_current_user)
    {
        ostr << "DEFINER";
        ostr << " = ";
        if (definer && Poco::toUpper(definer->getBaseName()) == "CURRENT_USER")
        {
            /// Unquoted, a user named `CURRENT_USER` would be parsed back as the keyword.
            FormatSettings quoted_settings = settings;
            quoted_settings.identifier_quoting_rule = IdentifierQuotingRule::Always;
            definer->format(ostr, quoted_settings, state, frame);
        }
        else if (definer)
            definer->format(ostr, settings, state, frame);
        else
            ostr << "CURRENT_USER";
        ostr << " ";
    }

    ostr << "SQL SECURITY";
    switch (*type)
    {
        case SQLSecurityType::INVOKER:
            ostr << " INVOKER";
            break;
        case SQLSecurityType::DEFINER:
            ostr << " DEFINER";
            break;
        case SQLSecurityType::NONE:
            ostr << " NONE";
            break;
    }
}

}
