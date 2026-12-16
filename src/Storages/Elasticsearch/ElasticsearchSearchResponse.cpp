#include <Storages/Elasticsearch/ElasticsearchSearchResponse.h>

#include <Columns/IColumn.h>
#include <Formats/JSONUtils.h>
#include <IO/ReadHelpers.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Parser.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace
{

String firstFailureReason(const Poco::JSON::Object & shards)
{
    auto failures = shards.getArray("failures");
    if (!failures || failures->size() == 0)
        return {};

    auto failure = failures->getObject(0);
    if (!failure)
        return {};

    auto reason = failure->getObject("reason");
    if (!reason)
        return {};

    return reason->optValue<String>("reason", "");
}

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

void validateElasticsearchShards(const Poco::JSON::Object::Ptr & shards)
{
    if (!shards)
        return;

    const auto failed = shards->optValue<Int64>("failed", -1);
    const auto total = shards->optValue<Int64>("total", -1);
    if (failed < 0 || total < 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no '_shards' counters");
    if (failed == 0)
        return;

    throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
        "Elasticsearch operation failed on {} of {} shards, first failure: {}", failed, total, firstFailureReason(*shards));
}

ElasticsearchSearchResponse::ElasticsearchSearchResponse(
    std::unique_ptr<ReadBuffer> in_, const ElasticsearchHitColumns & hit_columns_, const FormatSettings & format_settings_)
    : in(std::move(in_))
    , hit_columns(hit_columns_)
    , format_settings(format_settings_)
{
    readHeader();
}

void ElasticsearchSearchResponse::readRootField(const String & name)
{
    skipWhitespaceIfAny(*in);

    if (name == "pit_id")
    {
        readJSONString(pit_id, *in, format_settings.json);
    }
    else if (name == "timed_out")
    {
        bool timed_out = false;
        readBoolTextWord(timed_out, *in);
        if (timed_out)
            throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER, "Elasticsearch request timed out");
    }
    else if (name == "_shards")
    {
        String shards;
        readJSONObjectPossiblyInvalid(shards, *in);
        validateElasticsearchShards(parseElasticsearchJSONObject(shards));
    }
    else
    {
        skipJSONField(*in, name, format_settings.json);
    }
}

void ElasticsearchSearchResponse::readHeader()
{
    JSONUtils::skipObjectStart(*in);
    for (size_t i = 0;; ++i)
    {
        if (JSONUtils::checkAndSkipObjectEnd(*in))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no 'hits' object");
        if (i > 0)
            JSONUtils::skipComma(*in);

        auto name = JSONUtils::readFieldName(*in, format_settings.json);
        if (name == "hits")
            break;
        readRootField(name);
    }

    JSONUtils::skipObjectStart(*in);
    for (size_t i = 0;; ++i)
    {
        if (JSONUtils::checkAndSkipObjectEnd(*in))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no 'hits.hits' array");
        if (i > 0)
            JSONUtils::skipComma(*in);

        auto name = JSONUtils::readFieldName(*in, format_settings.json);
        if (name == "hits")
            break;
        skipWhitespaceIfAny(*in);
        skipJSONField(*in, name, format_settings.json);
    }

    JSONUtils::skipArrayStart(*in);
}

bool ElasticsearchSearchResponse::readHit(MutableColumns & columns)
{
    if (finished)
        return false;

    if (JSONUtils::checkAndSkipArrayEnd(*in))
    {
        readTail();
        finished = true;
        return false;
    }
    if (hits_read > 0)
        JSONUtils::skipComma(*in);

    last_sort.clear();
    hit_id.clear();
    bool has_source = false;
    bool has_id = false;
    bool has_index = false;
    bool has_sort = false;

    JSONUtils::skipObjectStart(*in);
    for (size_t i = 0; !JSONUtils::checkAndSkipObjectEnd(*in); ++i)
    {
        if (i > 0)
            JSONUtils::skipComma(*in);

        auto name = JSONUtils::readFieldName(*in, format_settings.json);
        skipWhitespaceIfAny(*in);

        if (name == "_index" && hit_columns.index_pos)
        {
            if (has_index)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Hit {} has more than one '_index' field", hitName());

            String index_name;
            readJSONString(index_name, *in, format_settings.json);
            columns[*hit_columns.index_pos]->insertData(index_name.data(), index_name.size());
            has_index = true;
        }
        else if (name == "_id")
        {
            if (has_id)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Hit {} has more than one '_id' field", hitName());

            readJSONString(hit_id, *in, format_settings.json);
            if (hit_columns.id_pos)
                columns[*hit_columns.id_pos]->insertData(hit_id.data(), hit_id.size());
            has_id = true;
        }
        else if (name == "_source" && hit_columns.source_pos)
        {
            if (has_source)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Hit {} has more than one '_source' field", hitName());

            readSource(*columns[*hit_columns.source_pos]);
            has_source = true;
        }
        else if (name == "sort")
        {
            if (has_sort)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Hit {} has more than one 'sort' field", hitName());

            readJSONArrayInto(last_sort, *in);
            has_sort = true;
        }
        else
        {
            skipJSONField(*in, name, format_settings.json);
        }
    }

    if (hit_columns.index_pos && !has_index)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Hit {} has no '_index'", hitName());

    if (hit_columns.id_pos && !has_id)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Hit {} has no '_id'", hitName());

    if (hit_columns.source_pos && !has_source)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Hit {} has no '_source'. You can read only the virtual columns '_id' and '_index'",
            hitName());

    ++hits_read;
    return true;
}

void ElasticsearchSearchResponse::readSource(IColumn & column)
{
    try
    {
        hit_columns.source_serialization->deserializeTextJSON(column, *in, format_settings);
    }
    catch (Exception & e)
    {
        e.addMessage("while reading the '_source' of hit {}", hitName());
        throw;
    }
}

String ElasticsearchSearchResponse::hitName() const
{
    if (hit_id.empty())
        return fmt::format("#{}", hits_read);
    return fmt::format("with _id '{}'", hit_id);
}

void ElasticsearchSearchResponse::readTail()
{
    JSONUtils::skipTheRestOfObject(*in, format_settings.json);

    while (!JSONUtils::checkAndSkipObjectEnd(*in))
    {
        JSONUtils::skipComma(*in);
        auto name = JSONUtils::readFieldName(*in, format_settings.json);
        readRootField(name);
    }

    skipWhitespaceIfAny(*in);
    if (!in->eof())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected data after the end of the Elasticsearch response");

    if (pit_id.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no 'pit_id'");
}

}
