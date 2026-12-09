#include <Storages/Elasticsearch/ElasticsearchFieldCatalog.h>
#include <Storages/Elasticsearch/ElasticsearchJSON.h>
#include <base/defines.h>
#include <fmt/format.h>
#include <Poco/JSON/Object.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/URI.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace 
{

struct MappingStructure
{
    Strings excluded_prefixes;
    UnorderedSetWithMemoryTracking<String> multi_field_names;
    UnorderedSetWithMemoryTracking<String> runtime_names;
};

using FiledsParametersMap = UnorderedMapWithMemoryTracking<String, Poco::JSON::Object::Ptr>;

String joinPath(const String & parent_path, const String & key)
{
    if (parent_path.empty())
        return key;
    return parent_path + "." + key;
}

void collectMappingStructure(const Poco::JSON::Object::Ptr & mapping, MappingStructure & mapping_structure, String prefix)
{
    auto type_field = mapping->optValue<String>("type", ""); 
        
    if (!prefix.empty() && type_field == "nested")
    {
        mapping_structure.excluded_prefixes.push_back(prefix);
        return ;
    }
        
    auto enabled = mapping->optValue<bool>("enabled", true);

    if (!prefix.empty() && !enabled)
    {
        mapping_structure.excluded_prefixes.push_back(prefix);
        return ;
    }

    auto fields = mapping->getObject("fields");

    if (fields)
    {
        for (const auto & [field_name, _] : *fields)
        {
            String prefix_for_multi_field = joinPath(prefix, field_name);
            mapping_structure.multi_field_names.insert(std::move(prefix_for_multi_field));
        }
    }
        
    auto properties = mapping->getObject("properties");

    if (properties)
    {
        for (const auto & [key, value] : *properties)
        {
            if (value.type() != typeid(Poco::JSON::Object::Ptr))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected Elasticsearch mapping response: '{}' is not an object", key);
  
            auto child = value.extract<Poco::JSON::Object::Ptr>();
            String prefix_new = joinPath(prefix, key);
            collectMappingStructure(child, mapping_structure, std::move(prefix_new));
        }
    }
}

ElasticsearchFieldCatalog buildCatalog(const Poco::JSON::Object::Ptr & mapping, const Poco::JSON::Object::Ptr & mapping_with_fields)
{
    ElasticsearchFieldCatalog catalog;
    MappingStructure mapping_structure;
    FiledsParametersMap fields_parameters_map;

    collectMappingStructure(mapping, mapping_structure, "");
    collectFieldParameters(mapping_with_fields, fields_parameters_map);

    for (auto [path, json_object] : fields_parameters_map)
    {
        auto field_info = tryBuildFieldInfo(mapping_structure, path, json_object);

        if (field_info)
            catalog.catalog.emplace(std::move(path), std::move(field_info.value());
    }
}

}

ElasticsearchFieldCatalog parseElasticsearchFieldCatalog(const Poco::JSON::Object::Ptr & mapping_response, const Poco::JSON::Object::Ptr & field_mapping_response)
{
    if (mapping_response->size() != field_mapping_response->size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Elasticsearch returned {} indices in the `_mapping` response and {} in the `_mapping/field` response",
            mapping_response->size(), field_mapping_response->size());
    
    std::vector<ElasticsearchFieldCatalog> catalogs;
    for (const auto & [index_name, mapping_of_index] : *mapping_response)
    {
        if (mapping_of_index.type() != typeid(Poco::JSON::Object::Ptr))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected Elasticsearch mapping response: '{}' is not an object", it.first);
      
        auto mapping_of_index_casted = mapping_of_index.extract<Poco::JSON::Object::Ptr>();
        auto mapping_of_index_object = mapping_of_index_casted->getObject("mappings");

        if (!mapping_of_index_object)
            throw Exception(ErrorCodes::INCORRECT_DATA, "No mapping field in index");
        
        auto mapping_of_index_with_fields = field_mapping_response->getObject(index_name);

        if (!mapping_of_index_with_fields)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Elasticsearch `_mapping/field` response has no object for index '{}' from the `_mapping` response",
                index_name);

        auto mapping_of_index_with_fields_object = mapping_of_index_with_fields->getObject("mappings");

        if (!mapping_of_index_with_fields_object)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Elasticsearch `_mapping/field` response has no object mappings for index '{}' from the `_mapping` response",
                index_name);
                

        auto catalog = buildCatalog(mapping_of_index_object, mapping_of_index_with_fields_object)

        
    }

    for (const auto & [key, value] )
}

ElasticsearchFieldCatalog fetchElasticsearchFieldCatalog(const ElasticsearchTransport & transport, const String & index)
{
    String encoded_index;
    Poco::URI::encode(index, "/", encoded_index);
    std::string path_for_mapping = fmt::format("/{}/_mapping", encoded_index);
    std::string path_for_mapping_with_fields = fmt::format("/{}/_mapping/field/*?include_defaults=true", encoded_index);

    auto mapping = readElasticsearchJSONObject(*transport.sendRequest(Poco::Net::HTTPRequest::HTTP_GET, path_for_mapping, ""));
    auto mapping_with_fields = readElasticsearchJSONObject(*transport.sendRequest(Poco::Net::HTTPRequest::HTTP_GET, path_for_mapping_with_fields, ""));

    return parseElasticsearchFieldCatalog(mapping, mapping_with_fields);
}

}