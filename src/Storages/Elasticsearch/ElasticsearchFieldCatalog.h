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

/// Not all fields of an index, but only those that a filter can be translated for, by their path in `_source`.
/// A field that is not here (`nested`, runtime, not indexed, with a normalizer, ...) is never used in a filter.
/// If a pattern matches several indices, only the fields with the same properties in all of them are kept.
using ElasticsearchFieldCatalog = UnorderedMapWithMemoryTracking<String, ElasticsearchFieldInfo>;

ElasticsearchFieldCatalog fetchElasticsearchFieldCatalog(const ElasticsearchTransport & transport, const String & index);

ElasticsearchFieldCatalog parseElasticsearchFieldCatalog(const Poco::JSON::Object::Ptr & mapping_response, const Poco::JSON::Object::Ptr & field_mapping_response);

}
