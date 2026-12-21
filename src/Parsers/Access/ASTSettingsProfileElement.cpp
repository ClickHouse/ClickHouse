#include <Parsers/Access/ASTSettingsProfileElement.h>
#include <Common/HiddenSecret.h>
#include <Parsers/HiddenSecretsCollector.h>
#include <Core/SettingsSecrets.h>
#include <Parsers/formatSettingName.h>
#include <Common/FieldVisitorToString.h>
#include <Common/quoteString.h>
#include <IO/Operators.h>
#include <base/insertAtEnd.h>


namespace DB
{
namespace
{
    void formatProfileNameOrID(const String & str, bool is_id, WriteBuffer & ostr, const IAST::FormatSettings &)
    {
        if (is_id)
            ostr << "ID(" << quoteString(str) << ")";
        else
            ostr << backQuote(str);
    }

    void formatSettingsProfileElementsForAlter(std::string_view kind, const ASTSettingsProfileElements & elements, WriteBuffer & ostr, const IAST::FormatSettings & settings)
    {
        bool need_comma = false;

        size_t num_profiles = elements.getNumberOfProfiles();
        if (num_profiles > 0)
        {
            ostr << kind << " " << (num_profiles == 1 ? "PROFILE" : "PROFILES")
                 << " ";

            for (const auto & element : elements.elements)
            {
                if (!element->parent_profile.empty())
                {
                    if (need_comma)
                        ostr << ", ";
                    formatProfileNameOrID(element->parent_profile, /* is_id= */ false, ostr, settings);
                    need_comma = true;
                }
            }
        }

        size_t num_settings = elements.getNumberOfSettings();
        if (num_settings > 0)
        {
            if (need_comma)
                ostr << ", ";
            need_comma = false;

            ostr << kind << " " << (num_settings == 1 ? "SETTING" : "SETTINGS")
                 << " ";

            for (const auto & element : elements.elements)
            {
                if (!element->setting_name.empty())
                {
                    if (need_comma)
                        ostr << ", ";
                    element->format(ostr, settings);
                    need_comma = true;
                }
            }
        }
    }
}


void ASTSettingsProfileElement::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const
{
    if (!parent_profile.empty())
    {
        ostr << (use_inherit_keyword ? "INHERIT" : "PROFILE") << " "
                     ;
        formatProfileNameOrID(parent_profile, id_mode, ostr, settings);
        return;
    }

    formatSettingName(setting_name, ostr);

    const auto render = [&](const Field & field)
    {
        if (!settings.show_secrets)
        {
            if (auto masked = CoreSettings::renderSecretSettingValue(setting_name, field))
            {
                if (settings.hidden_secrets && *masked == HIDDEN_SECRET_LITERAL)
                    settings.hidden_secrets->add(field);
                else if (settings.hidden_secrets)
                    settings.hidden_secrets->add(applyVisitor(FieldVisitorToString{}, field), *masked);
                return *masked;
            }
        }
        return applyVisitor(FieldVisitorToString{}, field);
    };

    if (value)
    {
        ostr << " = " << render(*value);
    }

    if (min_value)
    {
        ostr << " MIN "
                      << render(*min_value);
    }

    if (max_value)
    {
        ostr << " MAX "
                      << render(*max_value);
    }

    if (writability)
    {
        switch (*writability)
        {
            case SettingConstraintWritability::WRITABLE:
                ostr << " WRITABLE"
                           ;
                break;
            case SettingConstraintWritability::CONST:
                ostr << " CONST"
                           ;
                break;
            case SettingConstraintWritability::CHANGEABLE_IN_READONLY:
                ostr << " CHANGEABLE_IN_READONLY"
                           ;
                break;
            case SettingConstraintWritability::MAX: break;
        }
    }
}


bool ASTSettingsProfileElement::hasSecretParts() const
{
    const auto is_secret = [this](const Field & field)
    { return CoreSettings::renderSecretSettingValue(setting_name, field).has_value(); };

    return (value && is_secret(*value)) || (min_value && is_secret(*min_value)) || (max_value && is_secret(*max_value))
        || std::any_of(disallowed_values.begin(), disallowed_values.end(), is_secret);
}


bool ASTSettingsProfileElements::empty() const
{
    for (const auto & element : elements)
        if (!element->empty())
            return false;
    return true;
}

size_t ASTSettingsProfileElements::getNumberOfSettings() const
{
    return std::count_if(elements.begin(), elements.end(), [](const auto & element){ return !element->setting_name.empty(); });
}

size_t ASTSettingsProfileElements::getNumberOfProfiles() const
{
    return std::count_if(elements.begin(), elements.end(), [](const auto & element){ return !element->parent_profile.empty(); });
}


bool ASTSettingsProfileElements::hasSecretParts() const
{
    return std::any_of(elements.begin(), elements.end(), [](const auto & element) { return element->hasSecretParts(); });
}


MutableASTPtr ASTSettingsProfileElements::clone() const
{
    auto res = make_intrusive<ASTSettingsProfileElements>(*this);

    for (auto & element : res->elements)
        element = boost::static_pointer_cast<ASTSettingsProfileElement>(element->clone());

    return res;
}


void ASTSettingsProfileElements::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const
{
    if (empty())
    {
        ostr << "NONE";
        return;
    }

    bool need_comma = false;
    for (const auto & element : elements)
    {
        if (need_comma)
            ostr << ", ";
        need_comma = true;

        element->format(ostr, settings);
    }
}


void ASTSettingsProfileElements::setUseInheritKeyword(bool use_inherit_keyword_)
{
    for (auto & element : elements)
        mutableChild(element).use_inherit_keyword = use_inherit_keyword_;
}


void ASTSettingsProfileElements::add(ASTSettingsProfileElements && other)
{
    insertAtEnd(elements, std::move(other.elements));
}


String ASTAlterSettingsProfileElements::getID(char) const
{
    return "AlterSettingsProfileElements";
}

MutableASTPtr ASTAlterSettingsProfileElements::clone() const
{
    auto res = make_intrusive<ASTAlterSettingsProfileElements>(*this);

    if (add_settings)
        res->add_settings = boost::static_pointer_cast<ASTSettingsProfileElements>(add_settings->clone());

    if (modify_settings)
        res->modify_settings = boost::static_pointer_cast<ASTSettingsProfileElements>(modify_settings->clone());

    if (drop_settings)
        res->drop_settings = boost::static_pointer_cast<ASTSettingsProfileElements>(drop_settings->clone());

    return res;
}

/// `drop_settings` carries setting names only.
bool ASTAlterSettingsProfileElements::hasSecretParts() const
{
    return (add_settings && add_settings->hasSecretParts()) || (modify_settings && modify_settings->hasSecretParts());
}

void ASTAlterSettingsProfileElements::formatImpl(WriteBuffer & ostr, const FormatSettings & format, FormatState &, FormatStateStacked) const
{
    bool need_comma = false;

    if (drop_all_settings)
    {
        ostr << "DROP ALL SETTINGS";
        need_comma = true;
    }

    if (drop_all_profiles)
    {
        if (need_comma)
            ostr << ", ";
        ostr << "DROP ALL PROFILES";
        need_comma = true;
    }

    if (drop_settings && !drop_settings->empty())
    {
        if (need_comma)
            ostr << ", ";
        formatSettingsProfileElementsForAlter("DROP", *drop_settings, ostr, format);
        need_comma = true;
    }

    if (add_settings && !add_settings->empty())
    {
        if (need_comma)
            ostr << ", ";
        formatSettingsProfileElementsForAlter("ADD", *add_settings, ostr, format);
        need_comma = true;
    }

    if (modify_settings && !modify_settings->empty())
    {
        if (need_comma)
            ostr << ", ";
        formatSettingsProfileElementsForAlter("MODIFY", *modify_settings, ostr, format);
    }
}

void ASTAlterSettingsProfileElements::add(ASTAlterSettingsProfileElements && other)
{
    drop_all_settings |= other.drop_all_settings;
    drop_all_profiles |= other.drop_all_profiles;

    if (other.add_settings)
    {
        if (!add_settings)
            add_settings = make_intrusive<ASTSettingsProfileElements>();
        mutableChild(add_settings).add(std::move(other.mutableChild(other.add_settings)));
    }

    if (other.add_settings)
    {
        if (!add_settings)
            add_settings = make_intrusive<ASTSettingsProfileElements>();
        mutableChild(add_settings).add(std::move(other.mutableChild(other.add_settings)));
    }

    if (other.modify_settings)
    {
        if (!modify_settings)
            modify_settings = make_intrusive<ASTSettingsProfileElements>();
        mutableChild(modify_settings).add(std::move(other.mutableChild(other.modify_settings)));
    }

    if (other.drop_settings)
    {
        if (!drop_settings)
            drop_settings = make_intrusive<ASTSettingsProfileElements>();
        mutableChild(drop_settings).add(std::move(other.mutableChild(other.drop_settings)));
    }
}

}
