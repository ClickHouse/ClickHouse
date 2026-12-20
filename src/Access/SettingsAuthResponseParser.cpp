#include <Access/SettingsAuthResponseParser.h>

#include <Access/resolveSetting.h>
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
Field jsonValueToField(const String & setting_name, const Poco::Dynamic::Var & json_value)
{
    if (json_value.isBoolean())
        return Field{json_value.extract<bool>()};

    if (json_value.isString())
    {
        try
        {
            return settingStringToValueUtil(setting_name, json_value.extract<String>());
        }
        catch (const Exception &)
        {
            return Field{json_value.extract<String>()};
        }
    }

    if (json_value.isInteger())
    {
        if (json_value.isSigned())
            return Field{json_value.extract<Int64>()};
        else
            return Field{json_value.extract<UInt64>()};
    }

    if (json_value.isNumeric())
        return Field{json_value.extract<Float64>()};

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported JSON value type in HTTP authentication response settings");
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
            else
                result.settings.emplace_back(key, settingCastValueUtil(key, jsonValueToField(key, value)));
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
