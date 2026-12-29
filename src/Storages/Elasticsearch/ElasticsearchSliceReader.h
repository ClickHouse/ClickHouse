#pragma once

#include <Columns/IColumn_fwd.h>
#include <Storages/Elasticsearch/ElasticsearchSearchResponse.h>
#include <Poco/JSON/Array.h>

namespace DB
{

class ElasticsearchReadSession;

class ElasticsearchSliceReader
{
public:
    explicit ElasticsearchSliceReader(std::shared_ptr<ElasticsearchReadSession> session_);

    size_t readPage(MutableColumns & columns, const ElasticsearchHitColumns & hit_columns);

    [[nodiscard]] bool isFinished() const { return is_finished; }

private:
    [[nodiscard]] Poco::JSON::Array::Ptr parseSort(const String & last_sort) const;

    bool is_finished = false;
    Poco::JSON::Array::Ptr last_sort_values;
    std::shared_ptr<ElasticsearchReadSession> session;
};

}
