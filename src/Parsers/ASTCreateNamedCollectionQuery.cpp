#include <Common/quoteString.h>
#include <Parsers/HiddenSecretsCollector.h>
#include <IO/Operators.h>
#include <Parsers/ASTCreateNamedCollectionQuery.h>
#include <Parsers/formatSettingName.h>
#include <Parsers/ASTExpressionList.h>
#include <Common/FieldVisitorToString.h>
#include <Common/HiddenSecret.h>


namespace DB
{

MutableASTPtr ASTCreateNamedCollectionQuery::clone() const
{
    return make_intrusive<ASTCreateNamedCollectionQuery>(*this);
}

void ASTCreateNamedCollectionQuery::formatImpl(WriteBuffer & ostr, const IAST::FormatSettings & settings, IAST::FormatState &, IAST::FormatStateStacked) const
{
    ostr << "CREATE ";
    if (or_replace)
        ostr << "OR REPLACE ";
    ostr << "NAMED COLLECTION ";
    if (if_not_exists)
        ostr << "IF NOT EXISTS ";
    ostr << backQuoteIfNeed(collection_name);

    formatOnCluster(ostr, settings);

    ostr << " AS ";
    bool first = true;
    for (const auto & change : changes)
    {
        if (!first)
            ostr << ", ";
        else
            first = false;

        formatSettingName(change.name, ostr);

        if (settings.show_secrets)
            ostr << " = " << applyVisitor(FieldVisitorToString(), change.value);
        else
        {
            ostr << " = " << HIDDEN_SECRET_LITERAL;
            if (settings.hidden_secrets)
                settings.hidden_secrets->add(change.value);
        }
        auto override_value = overridability.find(change.name);
        if (override_value != overridability.end())
            ostr << " " << (override_value->second ? "" : "NOT ") << "OVERRIDABLE";
    }
}

}
