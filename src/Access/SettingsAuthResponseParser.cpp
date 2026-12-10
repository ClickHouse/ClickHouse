#include <Access/SettingsAuthResponseParser.h>

#include <Access/resolveSetting.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

namespace DB
{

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
    Poco::JSON::Object::Ptr parsed_body;

    try
    {
        String body_text;
        readStringUntilEOF(body_text, *body);
        Poco::Dynamic::Var json = parser.parse(body_text);
        const Poco::JSON::Object::Ptr & obj = json.extract<Poco::JSON::Object::Ptr>();
        Poco::JSON::Object::Ptr settings_obj = obj->getObject(settings_key);

        if (settings_obj)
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
                    result.settings.insert(
                        result.settings.begin(), SettingChange{key, Field(is_dump ? std::move(unquoted) : std::move(name))});
                }
                else
                    result.settings.emplace_back(key, settingStringToValueUtil(key, value));
            }
        }
    }
    catch (...)
    {
        LOG_INFO(getLogger("HTTPAuthentication"), "Failed to parse settings from authentication response. Skip it.");
    }
    return result;
}

}
