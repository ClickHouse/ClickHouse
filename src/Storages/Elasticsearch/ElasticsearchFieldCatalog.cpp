#include <algorithm>
#include <array>
#include <limits>
#include <optional>
#include <string_view>
#include <Storages/Elasticsearch/ElasticsearchReadSession.h>
#include <Storages/Elasticsearch/ElasticsearchFieldCatalog.h>
#include <Storages/Elasticsearch/ElasticsearchJSON.h>
#include <base/types.h>
#include <fmt/format.h>
#include <Poco/JSON/Object.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/URI.h>
#include <Common/Exception.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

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
    VectorWithMemoryTracking<String> excluded_prefixes;
    UnorderedSetWithMemoryTracking<String> multi_field_names;
    UnorderedSetWithMemoryTracking<String> runtime_names;
};

using FieldParametersMap = UnorderedMapWithMemoryTracking<String, Poco::JSON::Object::Ptr>;

String joinPath(const String & parent_path, const String & key)
{
    if (parent_path.empty())
        return key;
    return parent_path + "." + key;
}

constexpr std::array<std::string_view, 7> allowed_types = {"keyword", "long", "integer", "short", "byte", "boolean", "date"};

constexpr std::array<std::string_view, 10> allowed_date_formats = {
    "strict_date_optional_time",
    "date_optional_time",
    "strict_date_time",
    "date_time",
    "strict_date_time_no_millis",
    "strict_date",
    "date",
    "yyyy-MM-dd",
    "yyyy-MM-dd HH:mm:ss",
    "epoch_millis",
};

bool isStandardDateFormat(std::string_view format)
{
    if (format.empty())
        return true;

    static constexpr std::string_view separator = "||";
    while (true)
    {
        size_t pos = format.find(separator);
        if (!std::ranges::contains(allowed_date_formats, format.substr(0, pos)))
            return false;
        if (pos == std::string_view::npos)
            return true;
        format.remove_prefix(pos + separator.size());
    }
}

void collectMappingStructure(const Poco::JSON::Object::Ptr & mapping, MappingStructure & mapping_structure, String prefix)
{
    auto type_field = mapping->optValue<String>("type", "");

    /// Elasticsearch indexes `nested` objects as separate hidden documents, so a usual query does not find their fields.
    if (!prefix.empty() && type_field == "nested")
    {
        mapping_structure.excluded_prefixes.push_back(prefix);
        return;
    }

    auto enabled = mapping->optValue<bool>("enabled", true);

    if (!prefix.empty() && !enabled)
    {
        mapping_structure.excluded_prefixes.push_back(prefix);
        return;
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

void collectFieldParameters(const Poco::JSON::Object::Ptr & mapping, FieldParametersMap & fields_parameters_map)
{
    for (const auto & [key, value] : *mapping)
    {
        if (value.type() != typeid(Poco::JSON::Object::Ptr))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected Elasticsearch `_mapping/field` response: entry '{}' is not an object", key);

        auto entry = value.extract<Poco::JSON::Object::Ptr>();
        auto mapping_for_field = entry->getObject("mapping");

        if (!mapping_for_field)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected Elasticsearch `_mapping/field` response: entry '{}' has no object 'mapping'", key);

        if (mapping_for_field->size() == 0)
            continue;

        if (mapping_for_field->size() > 1)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected Elasticsearch `_mapping/field` response: 'mapping' of entry '{}' has {} fields, expected one", key, mapping_for_field->size());

        const auto & [_, parameters_value] = *mapping_for_field->begin();

        if (parameters_value.type() != typeid(Poco::JSON::Object::Ptr))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected Elasticsearch `_mapping/field` response: parameters of entry '{}' are not an object", key);

        auto parameters = parameters_value.extract<Poco::JSON::Object::Ptr>();

        if (parameters->optValue<String>("type", "").empty())
            continue;

        fields_parameters_map.emplace(key, std::move(parameters));
    }
}

std::optional<ElasticsearchFieldInfo> tryBuildFieldInfo(
    const MappingStructure & mapping_structure,
    const FieldParametersMap & fields_parameters_map,
    const String & path,
    const Poco::JSON::Object::Ptr & field_parameters)
{
    /// A multi-field is not in `_source`, so ClickHouse reads it as a missing field.
    /// A runtime field hides the mapped field with the same name.
    if (mapping_structure.multi_field_names.contains(path) || mapping_structure.runtime_names.contains(path))
        return std::nullopt;

    for (const auto & prefix : mapping_structure.excluded_prefixes)
    {
        if (path.size() > prefix.size() && path.starts_with(prefix) && path[prefix.size()] == '.')
            return std::nullopt;
    }

    ElasticsearchFieldInfo field_info;
    field_info.query_path = path;
    Poco::JSON::Object::Ptr query_parameters = field_parameters;

    if (field_parameters->optValue<String>("type", "") == "text")
    {
        auto fields = field_parameters->getObject("fields");
        if (!fields)
            return std::nullopt;

        std::optional<String> keyword_subfield;
        for (const auto & [subfield_name, subfield_value] : *fields)
        {
            if (subfield_value.type() != typeid(Poco::JSON::Object::Ptr))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Unexpected Elasticsearch `_mapping/field` response: subfield '{}' of field '{}' is not an object", subfield_name, path);

            if (subfield_value.extract<Poco::JSON::Object::Ptr>()->optValue<String>("type", "") != "keyword")
                continue;

            if (keyword_subfield)
                return std::nullopt;

            keyword_subfield = subfield_name;
        }

        if (!keyword_subfield)
            return std::nullopt;

        field_info.query_path = joinPath(path, *keyword_subfield);
        if (mapping_structure.runtime_names.contains(field_info.query_path))
            return std::nullopt;

        auto it = fields_parameters_map.find(field_info.query_path);
        if (it == fields_parameters_map.end())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Elasticsearch `_mapping/field` response has no entry for multi-field '{}'", field_info.query_path);

        query_parameters = it->second;
    }

    field_info.es_type = query_parameters->optValue<String>("type", "");
    if (!std::ranges::contains(allowed_types, field_info.es_type))
        return std::nullopt;

    if (!query_parameters->optValue<bool>("index", true))
        return std::nullopt;

    if (!query_parameters->optValue<String>("normalizer", "").empty())
        return std::nullopt;

    auto ignore_above = query_parameters->get("ignore_above");
    if (!ignore_above.isEmpty())
    {
        auto value = ignore_above.convert<UInt64>();
        /// The default value means that there is no limit.
        if (value != static_cast<UInt64>(std::numeric_limits<Int32>::max()))
            field_info.ignore_above = value;
    }

    field_info.may_have_unindexed_values = query_parameters->optValue<bool>("ignore_malformed", false);

    if (field_info.es_type == "date")
        field_info.standard_date_format = isStandardDateFormat(query_parameters->optValue<String>("format", ""));

    return field_info;
}

ElasticsearchFieldCatalog buildCatalog(const Poco::JSON::Object::Ptr & mapping, const Poco::JSON::Object::Ptr & mapping_with_fields)
{
    if (!mapping->optValue<bool>("enabled", true))
        return {};

    ElasticsearchFieldCatalog catalog;
    MappingStructure mapping_structure;
    FieldParametersMap fields_parameters_map;

    collectMappingStructure(mapping, mapping_structure, "");

    if (auto runtime = mapping->getObject("runtime"))
    {
        for (const auto & [name, _] : *runtime)
        {
            mapping_structure.runtime_names.insert(name);

            auto subfields = runtime->getObject(name)->getObject("fields");
            if (!subfields)
                continue;

            for (const auto & [subfield_name, subfield_value] : *subfields)
                mapping_structure.runtime_names.insert(joinPath(name, subfield_name));
        }
    }

    collectFieldParameters(mapping_with_fields, fields_parameters_map);

    for (const auto & [path, json_object] : fields_parameters_map)
    {
        auto field_info = tryBuildFieldInfo(mapping_structure, fields_parameters_map, path, json_object);

        if (field_info.has_value())
            catalog.emplace(path, std::move(field_info.value()));
    }
    return catalog;
}

void mergeIndexCatalogs(ElasticsearchFieldCatalog & catalog_base, const ElasticsearchFieldCatalog & other_catalog)
{
    std::erase_if(catalog_base, [&](const auto & entry)
    {
        auto it = other_catalog.find(entry.first);
        return it == other_catalog.end() || it->second != entry.second;
    });
}

}

ElasticsearchFieldCatalog parseElasticsearchFieldCatalog(const Poco::JSON::Object::Ptr & mapping_response, const Poco::JSON::Object::Ptr & field_mapping_response)
{
    if (mapping_response->size() != field_mapping_response->size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Elasticsearch returned {} indices in the `_mapping` response and {} in the `_mapping/field` response",
            mapping_response->size(), field_mapping_response->size());

    std::optional<ElasticsearchFieldCatalog> catalog_base;
    for (const auto & [index_name, index_value] : *mapping_response)
    {
        if (index_value.type() != typeid(Poco::JSON::Object::Ptr))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected Elasticsearch `_mapping` response: index '{}' is not an object", index_name);

        auto index_object = index_value.extract<Poco::JSON::Object::Ptr>();
        auto structure_mappings = index_object->getObject("mappings");

        if (!structure_mappings)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected Elasticsearch `_mapping` response: index '{}' has no object 'mappings'", index_name);

        auto parameters_index_object = field_mapping_response->getObject(index_name);

        if (!parameters_index_object)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Elasticsearch `_mapping/field` response has no object for index '{}' from the `_mapping` response",
                index_name);

        auto parameters_mappings = parameters_index_object->getObject("mappings");

        if (!parameters_mappings)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Unexpected Elasticsearch `_mapping/field` response: index '{}' has no object 'mappings'",
                index_name);

        auto catalog = buildCatalog(structure_mappings, parameters_mappings);

        if (catalog_base.has_value())
            mergeIndexCatalogs(*catalog_base, catalog);
        else
            catalog_base.emplace(std::move(catalog));
    }
    return std::move(catalog_base).value_or(ElasticsearchFieldCatalog{});
}

ElasticsearchFieldCatalog fetchElasticsearchFieldCatalog(const ElasticsearchTransport & transport, const String & index)
{
    String encoded_index;
    Poco::URI::encode(index, "/?#", encoded_index);
    String path_for_mapping = fmt::format("/{}/_mapping", encoded_index);
    String path_for_mapping_with_fields = fmt::format("/{}/_mapping/field/*?include_defaults=true", encoded_index);

    /// We need both responses: only `_mapping` shows which objects are `nested` and which fields are runtime,
    /// and only `_mapping/field` returns the parameters that are not set explicitly, such as `ignore_malformed`.
    auto mapping_with_fields = readElasticsearchJSONObject(*transport.sendRequest(Poco::Net::HTTPRequest::HTTP_GET, path_for_mapping_with_fields, ""));
    auto mapping = readElasticsearchJSONObject(*transport.sendRequest(Poco::Net::HTTPRequest::HTTP_GET, path_for_mapping, ""));

    return parseElasticsearchFieldCatalog(mapping, mapping_with_fields);
}

}
