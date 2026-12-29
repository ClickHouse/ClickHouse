#include <memory>
#include <Columns/IColumn_fwd.h>
#include <Storages/Elasticsearch/ElasticsearchReadSession.h>
#include <Storages/Elasticsearch/ElasticsearchSearchResponse.h>
#include <Storages/Elasticsearch/ElasticsearchSliceReader.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Parser.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

ElasticsearchSliceReader::ElasticsearchSliceReader(std::shared_ptr<ElasticsearchReadSession> session_)
    : session(std::move(session_))
{
}

size_t ElasticsearchSliceReader::readPage(MutableColumns & columns, const ElasticsearchHitColumns & hit_columns)
{
    auto response = session->searchIndex(hit_columns, last_sort_values);
    while (response->readHit(columns))
    {
    }
    session->updatePointInTime(response->pitId());

    size_t num_rows = response->hitsRead();

    if (num_rows > 0)
        last_sort_values = parseSort(response->lastSort());

    is_finished = num_rows < session->pageSize();
    return num_rows;
}

Poco::JSON::Array::Ptr ElasticsearchSliceReader::parseSort(const String & last_sort) const
{
    Poco::JSON::Array::Ptr sort_values;
    try
    {
        Poco::JSON::Parser parser;
        sort_values = parser.parse(last_sort).extract<Poco::JSON::Array::Ptr>();
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse 'sort' of the last Elasticsearch hit: {}", e.displayText());
    }

    const auto sort_keys =session->getSortKeys();
    bool valid_sort = sort_values && sort_values->size() == sort_keys.size();
    for (unsigned i = 0; valid_sort && i < sort_keys.size(); ++i)
        valid_sort = !sort_values->isNull(i) && sort_values->get(i).isInteger();

    if (!valid_sort)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Elasticsearch response has no valid 'sort' in the last hit: {}", last_sort);

    return sort_values;
}
}
