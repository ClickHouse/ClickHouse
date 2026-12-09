#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Storages/Elasticsearch/ElasticsearchClient.h>
#include <Poco/JSON/Object.h>

namespace DB
{

struct ElasticsearchFieldInfo
{
    String query_path;                      
    String es_type;
    std::optional<UInt64> ignore_above; 
    bool may_have_unindexed_values = false;
    bool standard_date_format = true;
};

struct ElasticsearchFieldCatalog
{
    UnorderedMapWithMemoryTracking<String, ElasticsearchFieldInfo> catalog;

    const ElasticsearchFieldInfo * tryGet(const String & path);
};

ElasticsearchFieldCatalog fetchElasticsearchFieldCatalog(const ElasticsearchTransport &, const String &);

ElasticsearchFieldCatalog parseElasticsearchFieldCatalog(const Poco::JSON::Object::Ptr & mapping, const Poco::JSON::Object::Ptr & field_mapping);
}