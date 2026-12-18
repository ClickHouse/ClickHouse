#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>

#include <memory>
#include <optional>

/// What a server does with the `metadata.json` of an Iceberg table when it opens the table and its current snapshot:
/// `IcebergMetadata::initializePersistentTableComponents`, the default path of `getStateImpl` and
/// `buildStorageMetadataFromState`. The reader's functions are called in its order with its arguments, and where the
/// reader throws, the harness stops too. The table is an `iceberg('s3://bucket/warehouse/db/table')`.

namespace DB::Iceberg
{

namespace FuzzedTable
{
constexpr auto metadata_path = "warehouse/db/table/metadata/v1.metadata.json";
constexpr auto table_path = "warehouse/db/table";
}

struct OpenedIcebergMetadata
{
    Poco::JSON::Object::Ptr metadata;
    IcebergSchemaProcessorPtr schema_processor;
    Int32 format_version;
    String location;
    IcebergPathResolver path_resolver;
    Int32 schema_id;
    /// nullptr if the table has no current snapshot.
    Poco::JSON::Object::Ptr current_snapshot;
    IcebergSchemaProcessor::LegacySchemaScopePtr legacy_schema_scope;
    NamesAndTypesList columns;
};

/// Up to the read of the manifest list of the current snapshot. `std::nullopt` where the reader throws for a reason
/// that is checked here; the other throws propagate.
inline std::optional<OpenedIcebergMetadata> openIcebergMetadata(const String & json)
{
    auto metadata = parseMetadataJSONString(json, FuzzedTable::metadata_path);
    validateTableMetadata(*metadata, FuzzedTable::metadata_path);

    const auto format_version = metadata->getValue<Int32>(f_format_version);
    const auto location = metadata->getValue<String>(f_location);
    if (metadata->has(f_table_uuid))
        (void)normalizeUuid(metadata->getValue<String>(f_table_uuid));

    const auto table_root = IcebergPathResolver::deriveTableRoot(location, FuzzedTable::table_path, FuzzedTable::metadata_path).table_root;
    IcebergPathResolver path_resolver(
        location, table_root, BlobStorageDescription{.type_name = "s3", .namespace_name = "bucket", .allow_foreign_namespaces = true});
    /// `UTC` is the default of `iceberg_timezone_for_timestamptz`.
    auto schema_processor = std::make_shared<IcebergSchemaProcessor>(/* allow_geo_parser_ */ true, "UTC");

    IcebergSchemaProcessor::checkTableSchemas(*metadata);
    const Int32 schema_id = IcebergMetadata::parseTableSchema(metadata, *schema_processor);

    Poco::JSON::Object::Ptr current_snapshot;
    const Int64 current_snapshot_id = !metadata->has(f_current_snapshot_id) || metadata->isNull(f_current_snapshot_id)
        ? -1
        : metadata->getValue<Int64>(f_current_snapshot_id);
    if (current_snapshot_id >= 0)
    {
        if (!metadata->has(f_snapshots))
            return std::nullopt;
        auto snapshots = metadata->get(f_snapshots).extract<Poco::JSON::Array::Ptr>();
        if (!metadata->has(f_schemas))
            schema_processor->addIcebergTableSchema(parseCurrentTableSchema(metadata).first);
        schema_processor->registerMetadata(metadata);

        for (size_t i = snapshots->size(); i > 0 && !current_snapshot; --i)
        {
            auto snapshot = snapshots->getObject(static_cast<UInt32>(i - 1));
            if (snapshot->getValue<Int64>(f_metadata_snapshot_id) == current_snapshot_id)
                current_snapshot = snapshot;
        }
        if (!current_snapshot)
            return std::nullopt;

        if (!current_snapshot->has(f_manifest_list) && !current_snapshot->has(f_manifests))
            return std::nullopt;
        if (current_snapshot->has(f_summary))
        {
            auto summary = current_snapshot->get(f_summary).extract<Poco::JSON::Object::Ptr>();
            for (const auto * field : {f_total_records, f_total_files_size, f_total_position_deletes, f_total_equality_deletes})
                if (summary->has(field))
                    (void)summary->getValue<Int64>(field);
            if (summary->has(f_refresh_cursor))
                (void)summary->getValue<String>(f_refresh_cursor);
        }
        if (current_snapshot->has(f_schema_id) && !current_snapshot->isNull(f_schema_id))
            (void)current_snapshot->getValue<Int32>(f_schema_id);
        else
            (void)parseCurrentTableSchema(metadata);
        (void)tryGetPartitionSpecs(metadata);
        if (current_snapshot->has(f_manifest_list))
            (void)path_resolver.resolve(IcebergPathFromMetadata::deserialize(current_snapshot->getValue<String>(f_manifest_list)));
    }

    return OpenedIcebergMetadata{
        .metadata = metadata,
        .schema_processor = schema_processor,
        .format_version = format_version,
        .location = location,
        .path_resolver = std::move(path_resolver),
        .schema_id = schema_id,
        .current_snapshot = current_snapshot,
        .legacy_schema_scope = nullptr,
        .columns = {},
    };
}

/// What the reader does after the read of the manifest list: the rest of the snapshot, the columns and the sorting key.
inline void finishIcebergMetadata(OpenedIcebergMetadata & opened, const ContextPtr & context)
{
    const auto & metadata = opened.metadata;
    if (opened.current_snapshot)
    {
        auto name_mapping = getNameMapping(metadata);
        opened.legacy_schema_scope = IcebergSchemaProcessor::makeLegacySchemaScope(metadata, name_mapping);
    }

    opened.columns = *opened.schema_processor->getClickHouseTableSchemaById(opened.schema_id);
    ColumnsDescription description(opened.columns);

    if (!metadata->has(f_sort_orders) && opened.format_version == 1)
        return;
    (void)getSortingKeyDescriptionFromMetadata(
        metadata, *opened.schema_processor->getClickHouseTableSchemaById(parseCurrentTableSchema(metadata).second), context);
    (void)metadata->getValue<Int64>(f_default_sort_order_id);
}

}
