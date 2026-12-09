#include <Storages/Elasticsearch/ElasticsearchJSON.h>
#include <Poco/JSON/Parser.h>
#include <Common/Exception.h>
#include <IO/ReadHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

Poco::JSON::Object::Ptr parseElasticsearchJSONObject(const String & data)
{
    try
    {
        Poco::JSON::Parser parser;
        auto object = parser.parse(data).extract<Poco::JSON::Object::Ptr>();
        if (!object)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse Elasticsearch response: not a JSON object");
        return object;
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse Elasticsearch response: {}", e.displayText());
    }
}

Poco::JSON::Object::Ptr readElasticsearchJSONObject(ReadBuffer & in)
{
    String data;
    readStringUntilEOF(data, in);
    return parseElasticsearchJSONObject(data);
}
}

