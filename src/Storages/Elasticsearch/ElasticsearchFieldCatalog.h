#pragma once

#include <optional>
#include <base/types.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Poco/JSON/Object.h>

namespace DB
{

class ElasticsearchTransport;

struct ElasticsearchFieldInfo
{
    String query_path;
    String es_type;
    std::optional<UInt64> ignore_above;
    bool may_have_unindexed_values = false;
    bool standard_date_format = true;

    bool operator==(const ElasticsearchFieldInfo &) const = default;
};

using ElasticsearchFieldCatalog = UnorderedMapWithMemoryTracking<String, ElasticsearchFieldInfo>;

ElasticsearchFieldCatalog fetchElasticsearchFieldCatalog(const ElasticsearchTransport & transport, const String & index);

ElasticsearchFieldCatalog parseElasticsearchFieldCatalog(const Poco::JSON::Object::Ptr & mapping_response, const Poco::JSON::Object::Ptr & field_mapping_response);

}
