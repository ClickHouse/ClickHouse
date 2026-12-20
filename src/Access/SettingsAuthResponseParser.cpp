#include <Access/SettingsAuthResponseParser.h>

#include <Access/resolveSetting.h>
#include <Core/BaseSettings.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{
/// A custom setting takes the JSON value itself. A string in the dump format, like `'text'` or `UInt64_15`, is decoded as before.
Field customSettingValue(const String & key, const Poco::Dynamic::Var & value)
{
    if (value.isBoolean())
        return value.extract<bool>();
    if (value.isInteger())
        return value.isSigned() ? Field(value.convert<Int64>()) : Field(value.convert<UInt64>());
    if (value.isNumeric())
        return value.extract<Float64>();
    if (!value.isString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting '{}' takes a JSON string, number or boolean", key);

    const auto & str = value.extract<String>();
    try
    {
        return Field::restoreFromDump(str, /* plain_string_fallback = */ true);
    }
    catch (Exception & e)
    {
        e.addMessage("while setting '{}' to value '{}'", key, BaseSettingsHelpers::formatValueForErrorMessage(str));
        throw;
    }
}
}

SettingsAuthResponseParser::Result
SettingsAuthResponseParser::parse(const Poco::Net::HTTPResponse & response, ReadBuffer * body) const
{
    Result result;

    if (response.getStatus() != Poco::Net::HTTPResponse::HTTPStatus::HTTP_OK)
        return result;
    result.is_ok = true;

    if (!body)
        return result;

    Poco::JSON::Parser parser;
    Poco::JSON::Object::Ptr settings_obj;

    try
    {
        String body_text;
        readStringUntilEOF(body_text, *body);
        Poco::Dynamic::Var json = parser.parse(body_text);
        const Poco::JSON::Object::Ptr & obj = json.extract<Poco::JSON::Object::Ptr>();
        settings_obj = obj->getObject(settings_key);
    }
    catch (...)
    {
        LOG_INFO(getLogger("HTTPAuthentication"), "Failed to parse settings from authentication response. Skip it.");
        return result;
    }

    if (!settings_obj)
        return result;

    try
    {
        for (const auto & [key, value] : *settings_obj)
        {
            /// A JSON object has no order, so `profile` goes first for its constraints to bind the other settings.
            if (key == "profile")
            {
                String name = value.convert<String>();
                /// The dump form `'name'` is accepted too; any other value is the name itself.
                std::string_view dump = name;
                trim(dump);
                ReadBufferFromString buf(dump);
                String unquoted;
                bool is_dump = dump.starts_with('\'') && tryReadQuotedString(unquoted, buf) && buf.eof();
                result.settings.insert(result.settings.begin(), SettingChange{key, Field(is_dump ? unquoted : name)});
            }
            else if (settingIsBuiltin(key))
                result.settings.emplace_back(key, settingStringToValueUtil(key, value));
            else
                result.settings.emplace_back(key, customSettingValue(key, value));
        }
    }
    catch (...)
    {
        /// The settings are applied all or nothing: a value that cannot be converted rejects the login.
        result.settings_error = std::current_exception();
    }
    return result;
}

}
