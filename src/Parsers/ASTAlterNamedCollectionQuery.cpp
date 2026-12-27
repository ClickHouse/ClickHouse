#include <Common/quoteString.h>
#include <Parsers/HiddenSecretsCollector.h>
#include <Common/FieldVisitorToString.h>
#include <Common/HiddenSecret.h>
#include <IO/Operators.h>
#include <Parsers/ASTAlterNamedCollectionQuery.h>
#include <Parsers/formatSettingName.h>

namespace DB
{

MutableASTPtr ASTAlterNamedCollectionQuery::clone() const
{
    return make_intrusive<ASTAlterNamedCollectionQuery>(*this);
}

void ASTAlterNamedCollectionQuery::formatImpl(WriteBuffer & ostr, const IAST::FormatSettings & settings, IAST::FormatState &, IAST::FormatStateStacked) const
{
    ostr << "ALTER NAMED COLLECTION ";
    if (if_exists)
        ostr << "IF EXISTS ";
    ostr << backQuoteIfNeed(collection_name);
    formatOnCluster(ostr, settings);
    if (!changes.empty())
    {
        ostr << " SET ";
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
    if (!delete_keys.empty())
    {
        ostr << " DELETE ";
        bool first = true;
        for (const auto & key : delete_keys)
        {
            if (!first)
                ostr << ", ";
            else
                first = false;

            /// The parser reads each key of `DELETE` as one identifier, unlike the keys of `SET`.
            /// Thus `formatSettingName` is not applicable: it writes `a.b` without quotes.
            ostr << backQuoteIfNeed(key);
        }
    }
}

}
