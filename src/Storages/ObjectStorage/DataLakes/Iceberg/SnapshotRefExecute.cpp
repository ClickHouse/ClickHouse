#include "config.h"
#if USE_AVRO

#include <algorithm>
#include <chrono>
#include <limits>

#include <Poco/String.h>

#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DataLake/Common.h>
#include <Interpreters/Context.h>
#include <Processors/Sources/SourceFromSingleChunk.h>

#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExecuteCommandArgs.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergFieldParseHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotRefExecute.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>

#include <Common/isValidUTF8.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int LIMIT_EXCEEDED;
extern const int NOT_IMPLEMENTED;
extern const int ICEBERG_COMMIT_REJECTED;
}

namespace DataLakeStorageSetting
{
extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
}

namespace Setting
{
extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
}

namespace Iceberg
{

namespace
{

constexpr auto MAX_TRANSACTION_RETRIES = 1000;

void validateRefName(const String & name, std::string_view command)
{
    if (name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} requires a non-empty snapshot reference name", command);

    if (name == f_main)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} cannot target the reserved Iceberg reference 'main'", command);

    if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(name.data()), name.size()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} requires a valid UTF-8 snapshot reference name", command);
}

void throwIfCatalogCannotCommitRefs(const std::shared_ptr<DataLake::ICatalog> & catalog, std::string_view command)
{
    if (!catalog || catalog->isTransactional() || catalog->canPublishRewrittenMetadata())
        return;

    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "{} is not supported for this catalog; it does not publish rewritten Iceberg metadata",
        command);
}

String normalizeRefType(const String & type, std::string_view command)
{
    String lowered = Poco::toLower(type);
    if (lowered != f_branch && lowered != f_tag)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} type must be 'branch' or 'tag', got '{}'", command, type);
    return lowered;
}

Int64 currentSnapshotIdOrThrow(const Poco::JSON::Object::Ptr & metadata, std::string_view command)
{
    const Int64 snapshot_id = metadata->isNull(f_current_snapshot_id) ? -1 : metadata->getValue<Int64>(f_current_snapshot_id);
    if (snapshot_id < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} requires a current snapshot; the table has none", command);
    return snapshot_id;
}

/// An explicit `refs` map must include the implicit `main` branch.
Poco::JSON::Object::Ptr writableRefs(Poco::JSON::Object::Ptr metadata)
{
    auto refs = metadata->getObject(f_refs);
    if (!refs)
    {
        refs = new Poco::JSON::Object;
        metadata->set(f_refs, refs);
    }

    if (!refs->has(f_main) && !metadata->isNull(f_current_snapshot_id))
    {
        const auto current = metadata->getValue<Int64>(f_current_snapshot_id);
        if (current >= 0)
        {
            Poco::JSON::Object::Ptr main_ref = new Poco::JSON::Object;
            main_ref->set(f_metadata_snapshot_id, current);
            main_ref->set(f_type, f_branch);
            refs->set(f_main, main_ref);
        }
    }
    return refs;
}

Pipe resultPipe(const String & name, const String & type, Int64 snapshot_id, bool skipped)
{
    Block header{
        ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "name"),
        ColumnWithTypeAndName(make_intrusive<DataTypeString>(), "type"),
        ColumnWithTypeAndName(make_intrusive<DataTypeInt64>(), "snapshot_id"),
        ColumnWithTypeAndName(make_intrusive<DataTypeUInt8>(), "skipped"),
    };

    MutableColumns columns = header.cloneEmptyColumns();
    columns[0]->insert(name);
    columns[1]->insert(type);
    columns[2]->insert(snapshot_id);
    columns[3]->insert(UInt64(skipped ? 1 : 0));

    Chunk chunk(std::move(columns), 1);
    return Pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(header)), std::move(chunk)));
}

bool commitFileMetadata(
    const MetadataFileWithInfo & base,
    Poco::JSON::Object::Ptr metadata,
    const IcebergPathResolver & resolver,
    const String & write_format,
    const std::shared_ptr<DataLake::ICatalog> & catalog,
    const String & table_name,
    bool create_version_hint,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context)
{
    FileNamesGenerator filename_generator(resolver.getTableLocation(), catalog != nullptr, base.compression_method, write_format);
    filename_generator.setBaseMetadata(base.version, base.path);
    const auto metadata_info = filename_generator.generateMetadataPathWithInfo();
    const auto base_timestamp = metadata->getValue<Int64>(f_last_updated_ms);
    if (base_timestamp == std::numeric_limits<Int64>::max())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg last-updated-ms cannot be incremented");

    const Int64 commit_timestamp = std::max<Int64>(
        base_timestamp + 1,
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
    metadata->set(f_last_updated_ms, commit_timestamp);

    /// Other writers may only log previous versions. ClickHouse also logs the current file.
    const auto max_entries = context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max].value;
    const auto base_file = resolver.reverseResolve(base.path).serialize();
    const auto history = metadata->getArray(f_metadata_log);
    if (!history || history->size() == 0
        || history->getObject(static_cast<UInt32>(history->size() - 1))->getValue<String>(f_metadata_file) != base_file)
        appendToMetadataLog(metadata, base_file, base_timestamp, max_entries);
    appendToMetadataLog(metadata, metadata_info.path.serialize(), commit_timestamp, max_entries);

    if (!writeMetadataFile(resolver, metadata_info, stringifyJSON(metadata, 4), object_storage, context, /* verify_write_on_error */ true))
        return false;

    if (catalog)
    {
        const auto & [namespace_name, parsed_table_name] = DataLake::parseTableName(table_name);
        bool committed = false;
        try
        {
            committed = catalog->updateMetadata(
                namespace_name,
                parsed_table_name,
                resolver.resolveForCatalog(metadata_info.path),
                base.catalog_metadata_location,
                nullptr,
                metadata);
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::ICEBERG_COMMIT_REJECTED)
                removeRejectedMetadataFile(resolver, metadata_info, object_storage);
            throw;
        }
        if (!committed)
        {
            removeRejectedMetadataFile(resolver, metadata_info, object_storage);
            return false;
        }
    }

    /// Only a committed file may become visible through `version-hint.text`.
    if (!tryWriteVersionHintFile(
            resolver,
            metadata_info,
            filename_generator.generateVersionHint(),
            object_storage,
            context,
            create_version_hint,
            /* assert_version_exactly */ false))
        LOG_WARNING(getLogger("IcebergSnapshotRef"), "Committed {}, but could not advance `version-hint.text`", metadata_info.path);
    return true;
}

struct SnapshotRefOptions
{
    String name;
    String type;
    std::optional<Int64> snapshot_id;
    bool create = false;
    bool skip_if_unchanged = false;
};

SnapshotRefOptions parseOptions(const String & command, const ASTPtr & args)
{
    SnapshotRefOptions options;
    options.create = command == "create_snapshot_ref";
    if (!options.create && command != "drop_snapshot_ref")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown Iceberg snapshot reference command '{}'", command);

    ExecuteCommandArgs schema(command);
    schema.addPositional("name", Field::Types::String);
    if (options.create)
    {
        schema.addNamed("type", Field::Types::String);
        schema.addNamed("snapshot_id");
        schema.addDefault("type", Field(String(f_branch)));
    }
    const String skip_option = options.create ? "if_not_exists" : "if_exists";
    schema.addNamed(skip_option);
    schema.addDefault(skip_option, Field(UInt64(0)));

    const auto parsed = schema.parse(args);
    options.name = parsed.getAs<String>("name");
    validateRefName(options.name, command);
    if (options.create)
    {
        options.type = normalizeRefType(parsed.getAs<String>("type"), command);
        if (parsed.has("snapshot_id") && !parsed.get("snapshot_id").isNull())
            options.snapshot_id = fieldToInt64(parsed.get("snapshot_id"), command, "snapshot_id");
    }
    options.skip_if_unchanged = fieldToBool(parsed.get(skip_option), command, skip_option);
    return options;
}

}

Pipe executeSnapshotRef(
    const String & command,
    const ASTPtr & args,
    ContextPtr context,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & table,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const String & table_name)
{
    const auto options = parseOptions(command, args);
    throwIfCatalogCannotCommitRefs(catalog, command);
    auto log = getLogger("IcebergSnapshotRef");

    for (int attempt = 0; attempt < MAX_TRANSACTION_RETRIES; ++attempt)
    {
        const auto base = getLatestMetadataFileAndVersionWithCatalog(
            object_storage,
            catalog,
            table_name,
            table.table_path,
            data_lake_settings,
            table.metadata_cache,
            context,
            log.get(),
            table.table_uuid,
            table.metadata_compression_method,
            /* ignore_metadata_pointer_overrides */ true,
            [&](const String & path) { table.path_resolver.checkAccess(path); });

        table.path_resolver.checkAccess(base.path);
        const auto metadata = getMetadataJSONObject(
            base.path, object_storage, table.metadata_cache, context, log, base.compression_method, table.table_uuid);
        const auto refs = metadata->getObject(f_refs);
        const auto existing = refs ? refs->getObject(options.name) : Poco::JSON::Object::Ptr{};

        String type;
        Int64 snapshot_id = 0;
        if (existing)
        {
            snapshot_id = existing->getValue<Int64>(f_metadata_snapshot_id);
            type = existing->getValue<String>(f_type);
            if (options.create)
            {
                if (options.skip_if_unchanged)
                    return resultPipe(options.name, type, snapshot_id, true);
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg snapshot reference '{}' already exists", options.name);
            }
        }
        else
        {
            if (!options.create)
            {
                if (options.skip_if_unchanged)
                    return resultPipe(options.name, "", 0, true);
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg snapshot reference '{}' does not exist", options.name);
            }
            type = options.type;
            snapshot_id = options.snapshot_id ? *options.snapshot_id : currentSnapshotIdOrThrow(metadata, command);
            if (!hasSnapshot(metadata, snapshot_id))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "create_snapshot_ref snapshot id {} does not exist", snapshot_id);
        }

        bool committed = false;
        if (catalog && catalog->isTransactional())
        {
            const auto & [namespace_name, parsed_table_name] = DataLake::parseTableName(table_name);
            if (options.create)
            {
                const std::optional<Int64> expected_main = options.snapshot_id ? std::nullopt : std::optional<Int64>(snapshot_id);
                committed = !catalog->setSnapshotRef(
                    namespace_name, parsed_table_name, metadata, options.name, type, snapshot_id, expected_main).isNull();
            }
            else
                committed = !catalog->removeSnapshotRef(namespace_name, parsed_table_name, metadata, options.name).isNull();
        }
        else
        {
            auto updated = deepCopy(metadata);
            auto updated_refs = writableRefs(updated);
            if (options.create)
            {
                Poco::JSON::Object::Ptr ref = new Poco::JSON::Object;
                ref->set(f_metadata_snapshot_id, snapshot_id);
                ref->set(f_type, type);
                updated_refs->set(options.name, ref);
            }
            else
                updated_refs->remove(options.name);

            committed = commitFileMetadata(
                base,
                updated,
                table.path_resolver,
                write_format,
                catalog,
                table_name,
                data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint],
                object_storage,
                context);
        }

        if (committed)
        {
            table.invalidateMetadataCache();
            return resultPipe(options.name, type, snapshot_id, false);
        }
        LOG_DEBUG(log, "Commit conflict during {} for reference '{}', retrying", command, options.name);
    }

    throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Too many unsuccessful retries of {} for Iceberg snapshot reference '{}'", command, options.name);
}

}

}

#endif
