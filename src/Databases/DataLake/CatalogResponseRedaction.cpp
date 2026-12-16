#include <Databases/DataLake/CatalogResponseRedaction.h>

#include <Poco/Dynamic/Var.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <sstream>

namespace DataLake
{

namespace
{

constexpr std::string_view hidden_value = "[HIDDEN]";

Poco::Dynamic::Var redactValue(const Poco::Dynamic::Var & value);

Poco::JSON::Object::Ptr redactObject(const Poco::JSON::Object & object)
{
    Poco::JSON::Object::Ptr result = new Poco::JSON::Object(Poco::JSON_PRESERVE_KEY_ORDER);
    for (const auto & name : object.getNames())
    {
        if (isSecretCatalogPropertyName(name))
            result->set(name, std::string(hidden_value));
        else
            result->set(name, redactValue(object.get(name)));
    }
    return result;
}

Poco::JSON::Array::Ptr redactArray(const Poco::JSON::Array & array)
{
    Poco::JSON::Array::Ptr result = new Poco::JSON::Array;
    for (size_t i = 0; i < array.size(); ++i)
        result->add(redactValue(array.get(static_cast<unsigned int>(i))));
    return result;
}

Poco::Dynamic::Var redactValue(const Poco::Dynamic::Var & value)
{
    if (value.type() == typeid(Poco::JSON::Object::Ptr))
    {
        const auto & object = value.extract<Poco::JSON::Object::Ptr>();
        return object ? Poco::Dynamic::Var(redactObject(*object)) : value;
    }
    if (value.type() == typeid(Poco::JSON::Array::Ptr))
    {
        const auto & array = value.extract<Poco::JSON::Array::Ptr>();
        return array ? Poco::Dynamic::Var(redactArray(*array)) : value;
    }
    return value;
}

}

bool isSecretCatalogPropertyName(std::string_view name)
{
    static constexpr std::array<std::string_view, 8> secret_parts
        = {"secret", "token", "password", "credential", "access-key", "private-key", "sas-", "connection-string"};

    std::string lowered(name);
    std::transform(lowered.begin(), lowered.end(), lowered.begin(), [](unsigned char c) { return std::tolower(c); });
    /// A name ending in `.key` is a key itself, such as `adls.auth.shared-key.account.key` or `s3.sse.key`.
    return lowered.ends_with(".key")
        || std::any_of(secret_parts.begin(), secret_parts.end(), [&](std::string_view part) { return lowered.contains(part); });
}

std::string redactCatalogResponseForLog(const std::string & json_str)
{
    Poco::Dynamic::Var redacted;
    try
    {
        Poco::JSON::Parser parser;
        redacted = redactValue(parser.parse(json_str));
    }
    catch (const Poco::Exception &)
    {
        /// The text may hold credentials that could not be located, so none of it is returned.
        return fmt::format("<response that is not valid JSON, {} bytes>", json_str.size());
    }

    std::ostringstream out; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    if (redacted.type() == typeid(Poco::JSON::Object::Ptr))
        redacted.extract<Poco::JSON::Object::Ptr>()->stringify(out);
    else if (redacted.type() == typeid(Poco::JSON::Array::Ptr))
        redacted.extract<Poco::JSON::Array::Ptr>()->stringify(out);
    else
        out << "<response that is not a JSON object or array>";
    return out.str();
}

}
