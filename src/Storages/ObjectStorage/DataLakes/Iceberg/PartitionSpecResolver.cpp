#include <Storages/ObjectStorage/DataLakes/Iceberg/PartitionSpecResolver.h>

#if USE_AVRO

#include <DataTypes/DataTypeNullable.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ChunkPartitioner.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Common/Exception.h>

#include <Poco/JSON/Array.h>
#include <Poco/String.h>

namespace DB::ErrorCodes
{
extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace DB::Iceberg
{

PartitionSpecResolver::PartitionSpecResolver(
    Poco::JSON::Object::Ptr metadata_object_, IcebergSchemaProcessorPtr schema_processor_, ContextPtr context_)
    : metadata_object(metadata_object_)
    , schema_processor(std::move(schema_processor_))
    , context(std::move(context_))
{
}

const PartitionSpecResolver::ResolvedPartitionSpec & PartitionSpecResolver::resolve(Int32 spec_id, Int32 files_schema_id)
{
    if (auto it = resolved_specs.find({spec_id, files_schema_id}); it != resolved_specs.end())
        return it->second;

    const auto partitions_specs = metadata_object->getArray(f_partition_specs);
    const auto schemas = metadata_object->getArray(f_schemas);
    const auto current_schema_id = metadata_object->getValue<Int32>(f_current_schema_id);

    Poco::JSON::Object::Ptr spec;
    for (UInt32 i = 0; i < partitions_specs->size(); ++i)
    {
        auto candidate = partitions_specs->getObject(i);
        if (candidate->getValue<Int64>(f_spec_id) == spec_id)
        {
            spec = candidate;
            break;
        }
    }
    if (!spec)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg metadata does not contain a partition spec entry matching spec-id {}",
            spec_id);

    ResolvedPartitionSpec resolved;
    resolved.spec = spec;
    auto spec_fields = spec->getArray(f_fields);

    /// Partition field names and the schema source-ids they transform.
    std::vector<Int32> source_ids;
    for (UInt32 i = 0; i < spec_fields->size(); ++i)
    {
        auto spec_field = spec_fields->getObject(i);
        resolved.partition_columns.push_back(spec_field->getValue<String>(f_name));
        source_ids.push_back(spec_field->getValue<Int32>(f_source_id));
    }

    /// Derive partition value types from a schema that defines every source column the spec references, preferring the schema
    /// the source files were written with, then the current one, then any historical one; register all schemas first so they can be queried by id.
    for (UInt32 i = 0; i < schemas->size(); ++i)
        schema_processor->addIcebergTableSchema(schemas->getObject(i));

    const auto schema_for_spec = schema_processor->findSchemaForPartitionSpec(
        schemas, files_schema_id, current_schema_id, source_ids);
    if (!schema_for_spec)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "No Iceberg schema defines all source columns referenced by partition spec {}",
            spec_id);

    ChunkPartitioner partitioner(spec_fields, schema_for_spec->getArray(f_fields), context);
    resolved.partition_types = partitioner.getResultTypes();

    /// `truncate` of a column promoted from `int` to `long` is a `long`, the type in the current schema.
    /// Its keys recorded by older ClickHouse versions may not fit an `int`.
    for (UInt32 i = 0; i < spec_fields->size(); ++i)
    {
        const auto transform = parseTransformAndArgument(Poco::toLower(spec_fields->getObject(i)->getValue<String>(f_partition_transform)));
        const auto current_source = schema_processor->tryGetFieldCharacteristics(current_schema_id, source_ids[i]);
        if (transform && transform->transform_name == "icebergTruncate" && current_source
            && WhichDataType(removeNullable(current_source->type)).isInt64())
            resolved.partition_types[i] = partitioner.getTransformResultTypes()[i];
    }

    return resolved_specs.emplace(std::make_pair(spec_id, files_schema_id), std::move(resolved)).first->second;
}

}

#endif
