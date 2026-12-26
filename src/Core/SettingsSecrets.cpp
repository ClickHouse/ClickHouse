#include <Core/SettingsSecrets.h>
#include <Core/Field.h>
#include <Common/HiddenSecret.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/maskURIPassword.h>
#include <Common/quoteString.h>

#include <array>
#include <string_view>
#include <utility>

namespace DB::CoreSettings
{

namespace
{

/// Rewrites the value in place and returns whether anything was masked.
using ValueMaskingFunc = bool (*)(String &);

/// `maskURICredentials` for a setting that holds one whole URL.
bool maskURLCredentials(String & value)
{
    /// A statement is masked for logging before its settings are validated, so a value that no URI
    /// parser can read still reaches a log.
    if (findURIAuthority(value) == String::npos && value.contains('@'))
    {
        value = HIDDEN_SECRET;
        return true;
    }

    return maskURICredentials(value);
}

/// `query_masking_rules` and `maskCredentialsInText` for a setting that holds free text, as the query text that sets it is masked.
bool maskCredentialsInFreeText(String & value)
{
    String wiped = wipeSensitiveDataAndCutToLength(value, 0, true);
    bool masked = wiped != value;
    value = std::move(wiped);
    return maskCredentialsInText(value) || masked;
}

/// The settings of the query-level `Settings` collection whose value can carry a credential, and how
/// each one is masked.
///
/// Mirrors the per-engine `SETTINGS_TO_HIDE` maps (`Kafka_fwd.h`, `NATS_fwd.h`, ...), which do this
/// for table engine settings.
///
/// A `constexpr` array rather than a map, which would be constructed by a static initializer.
constexpr std::array<std::pair<std::string_view, ValueMaskingFunc>, 4> SETTINGS_TO_HIDE
{{
    {"format_avro_schema_registry_url", maskURLCredentials},
    {"url_base", maskURLCredentials},
    {"s3_base", maskURLCredentials},
    {"log_comment", maskCredentialsInFreeText},
}};

}

bool isSecretSetting(const String & setting_name)
{
    for (const auto & [name, mask] : SETTINGS_TO_HIDE)
        if (name == setting_name)
            return true;
    return false;
}

bool maskSettingValue(const String & setting_name, String & value)
{
    for (const auto & [name, mask] : SETTINGS_TO_HIDE)
        if (name == setting_name)
            return mask(value);
    return false;
}

bool maskSettingValue(const String & setting_name, const Field & field, String & value)
{
    CustomType custom;
    if (field.tryGet<CustomType>(custom) && custom.isSecret())
    {
        value = custom.toString(/* show_secrets */ false);
        return true;
    }
    return maskSettingValue(setting_name, value);
}

std::optional<String> renderSecretSettingValue(const String & setting_name, const Field & value)
{
    CustomType custom;
    if (value.tryGet<CustomType>(custom) && custom.isSecret())
        return custom.toString(/* show_secrets */ false);

    /// The value need not be a String: a valueless `SETTINGS format_avro_schema_registry_url` carries
    /// Bool `true`, and the AST JSON path can carry any `Field` type. This runs before any settings
    /// validation - `executeQueryImpl` masks the query for logging first - so demanding a String here
    /// would report `BAD_GET` instead of the setting's own `TYPE_MISMATCH`.
    String str;
    if (value.tryGet<String>(str) && maskSettingValue(setting_name, str))
        return quoteString(str);

    return {};
}

}
