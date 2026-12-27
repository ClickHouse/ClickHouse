#include <Parsers/ASTCreateIcebergWarehouseQuery.h>
#include <Parsers/HiddenSecretsCollector.h>

#include <Common/FieldVisitorToString.h>
#include <Common/HiddenSecret.h>
#include <Common/quoteString.h>
#include <Databases/DataLake/DataLakeConstants.h>
#include <IO/Operators.h>
#include <Parsers/formatSettingName.h>

#include <algorithm>


namespace DB
{

namespace
{

/// Values of these settings are hidden in logs.
bool isSecretSetting(std::string_view name)
{
    static const auto secret_settings = DataLake::settingsToHide();
    return secret_settings.contains(String(name));
}

}

MutableASTPtr ASTCreateIcebergWarehouseQuery::clone() const
{
    return make_intrusive<ASTCreateIcebergWarehouseQuery>(*this);
}

bool ASTCreateIcebergWarehouseQuery::hasSecretParts() const
{
    return std::ranges::any_of(changes, [](const auto & change) { return isSecretSetting(change.name); });
}

void ASTCreateIcebergWarehouseQuery::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const
{
    ostr << "CREATE ICEBERG WAREHOUSE ";
    if (if_not_exists)
        ostr << "IF NOT EXISTS ";
    ostr << backQuoteIfNeed(warehouse_name) << " SETTINGS ";

    bool first = true;
    for (const auto & change : changes)
    {
        if (!first)
            ostr << ", ";
        first = false;

        formatSettingName(change.name, ostr);
        if (settings.show_secrets || !isSecretSetting(change.name))
            ostr << " = " << applyVisitor(FieldVisitorToString(), change.value);
        else
        {
            ostr << " = " << HIDDEN_SECRET_LITERAL;
            if (settings.hidden_secrets)
                settings.hidden_secrets->add(change.value);
        }
    }
}

}
