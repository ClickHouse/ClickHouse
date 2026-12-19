#include <Core/BaseSettings.h>
#include <Formats/ParseError.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/FieldVisitorToString.h>
#include <Common/logger_useful.h>
#include <Common/maskURIPassword.h>

#include <fmt/ranges.h>

namespace DB
{

thread_local Strings BaseSettingsHelpers::unknown_settings;
thread_local bool BaseSettingsHelpers::unknown_settings_warning_logged = false;
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int TYPE_MISMATCH;
    extern const int UNKNOWN_SETTING;
}


void BaseSettingsHelpers::writeString(std::string_view str, WriteBuffer & out)
{
    writeStringBinary(str, out);
}


String BaseSettingsHelpers::readString(ReadBuffer & in)
{
    String str;
    readStringBinaryGrowing(str, in);
    return str;
}

String BaseSettingsHelpers::readName(ReadBuffer & in)
{
    String str;
    readStringBinaryGrowing(str, in, MAX_SETTING_NAME_SIZE);
    return str;
}


void BaseSettingsHelpers::writeFlags(Flags flags, WriteBuffer & out)
{
    writeVarUInt(flags, out);
}


UInt64 BaseSettingsHelpers::readFlags(ReadBuffer & in)
{
    UInt64 res = 0;
    readVarUInt(res, in);
    return res;
}

UnparsedSettingsChanges BaseSettingsHelpers::readUnparsed(ReadBuffer & in)
{
    UnparsedSettingsChanges changes;
    while (true)
    {
        String name = readName(in);
        if (name.empty()) /// An empty name marks the end of the sequence.
            break;

        if (changes.size() >= MAX_SETTINGS_IN_A_SEQUENCE)
            throwTooManySettings("settings");

        UInt64 flags = readFlags(in);
        String value = readString(in);
        changes.push_back({std::move(name), flags, std::move(value)});
    }
    return changes;
}

SettingsTierType BaseSettingsHelpers::getTier(UInt64 flags)
{
    int8_t tier = static_cast<int8_t>(flags & Flags::TIER);
    /// PRIVATE_PREVIEW is the largest encoding, so it bounds the valid range.
    if (tier > SettingsTierType::PRIVATE_PREVIEW)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown tier value: '{}'", tier);
    return static_cast<SettingsTierType>(tier);
}


void BaseSettingsHelpers::throwSettingNotFound(std::string_view name)
{
    throw Exception(ErrorCodes::UNKNOWN_SETTING, "Unknown setting '{}'", String{name});
}

void BaseSettingsHelpers::throwTooManySettings(std::string_view what)
{
    throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many {} received (maximum: {})", String{what}, MAX_SETTINGS_IN_A_SEQUENCE);
}

void BaseSettingsHelpers::throwNoBinarySerialization(std::string_view name, std::string_view type)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Setting '{}' of type {} does not support binary serialization", name, type);
}

void BaseSettingsHelpers::throwValuelessSettingIsNotBool(std::string_view name, std::string_view type)
{
    throw Exception(
        ErrorCodes::TYPE_MISMATCH,
        "Setting '{}' has type {}, so it cannot be set without a value. Write '{} = <value>'",
        String{name}, String{type}, String{name});
}

void BaseSettingsHelpers::throwValuelessSettingIsNotBool(std::string_view name)
{
    /// For consumers that read a `SettingChange` without a settings schema at hand, so they know the
    /// setting is not Bool but not what its type is.
    throw Exception(
        ErrorCodes::TYPE_MISMATCH,
        "Setting '{}' is not Bool, so it cannot be set without a value. Write '{} = <value>'",
        String{name}, String{name});
}

void BaseSettingsHelpers::throwValuelessSettingHasValue(std::string_view name)
{
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Setting '{}' is marked as written without a value, which stands for `{} = true`, "
        "but it carries a different value", String{name}, String{name});
}

String BaseSettingsHelpers::formatValueForErrorMessage(const Field & value)
{
    /// Masked before quoting: a quoted URL does not start with its scheme.
    if (value.getType() == Field::Types::String)
        return applyVisitor(FieldVisitorToString(), Field(formatValueForErrorMessage(value.safeGet<String>())));
    /// `FieldVisitorToString` shows the secrets of a custom type, like the arguments of `disk`.
    if (value.getType() == Field::Types::CustomType)
        return formatValueForErrorMessage(value.safeGet<CustomType>().toString(/*show_secrets=*/false));
    return formatValueForErrorMessage(applyVisitor(FieldVisitorToString(), value));
}

String BaseSettingsHelpers::formatValueForErrorMessage(String str)
{
    maskURICredentials(str);
    return str;
}

/// Log the summary of unknown settings as a warning instead of warning for each one separately.
void BaseSettingsHelpers::warningSettingNotFound(std::string_view name)
{
    unknown_settings.push_back(fmt::format("`{}`", name));

    if (!unknown_settings_warning_logged)
    {
        static size_t MAX_UNKNOWN_SETTINGS_FOR_LOGGING = 3;

        if (unknown_settings.size() > MAX_UNKNOWN_SETTINGS_FOR_LOGGING)
        {
            Strings first_few(unknown_settings.begin(), unknown_settings.begin() + MAX_UNKNOWN_SETTINGS_FOR_LOGGING);
            LOG_WARNING(
                getLogger("Settings"),
                "Unknown settings: {} and {} more, skipping",
                fmt::join(first_few, ", "),
                unknown_settings.size() - MAX_UNKNOWN_SETTINGS_FOR_LOGGING);
        }
        else
        {
            LOG_WARNING(getLogger("Settings"), "Unknown settings: {}, skipping", fmt::join(unknown_settings, ", "));
        }

        unknown_settings_warning_logged = true;
    }
}

bool BaseSettingsHelpers::skipInvalidSettingValue(std::string_view name, const Exception & e)
{
    if (e.code() != ErrorCodes::BAD_ARGUMENTS && !isParseError(e.code()))
        return false;

    LOG_WARNING(getLogger("Settings"), "Cannot parse the value of setting `{}`, skipping it: {}", name, e.message());
    return true;
}

void BaseSettingsHelpers::flushWarnings()
{
    unknown_settings.clear();
    unknown_settings_warning_logged = false;
}

}
