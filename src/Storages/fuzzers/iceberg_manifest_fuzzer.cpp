#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Formats/FormatFactory.h>
#include <Functions/registerFunctions.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <Interpreters/Context.h>
#include <Parsers/SecretArguments.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/fuzzers/openIcebergMetadata.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>

#include <Poco/Util/MapConfiguration.h>

#include <base/unit.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <optional>
#include <unordered_set>

#include <unistd.h>


/// The manifests of an Iceberg table, which a server reads from the object storage of the table for a query: the manifest
/// list of the current snapshot and a manifest that it names. The input is:
///
///     String metadata.json        as for `iceberg_metadata_fuzzer`
///     String manifest list        the file of `manifest-list` of the current snapshot, ignored for a snapshot with
///                                 the `manifests` of format version 1
///     String manifest file name   the entry of the list (or of `manifests`) whose path is it or ends with `/` and it
///                                 gives the values that the reader takes from an entry
///     the manifest                the rest of the input
///
/// where `String` is the VarUInt size and the bytes. The manifest is read to its last entry; its data files are not.

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

using namespace DB;

/// No engine is registered, so the secrets of their arguments are shown.
[[maybe_unused]] static const bool secret_arguments_finder_installed
    = (DB::setSecretArgumentsFinder(&DB::NoSecretArgumentsFinder::instance()), true);

namespace
{

ContextMutablePtr context;
ObjectStoragePtr object_storage;
/// For the read of the manifest list from `list_path`: `getManifestList` uses only the path resolver.
std::optional<Iceberg::PersistentTableComponents> list_components;
String list_path;
LoggerPtr logger;

}

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    static SharedContextHolder shared_context = Context::createShared();
    context = Context::createGlobal(shared_context.get());
    context->makeGlobalContext();
    /// No Poco application provides a configuration here, and the analysis of a key expression reads it.
    context->setConfig(new Poco::Util::MapConfiguration);

    MainThreadStatus::getInstance();

    registerFunctions();

    /// libFuzzer starts many processes for a merge, each with its own directory.
    static const auto directory = std::filesystem::temp_directory_path() / ("iceberg_manifest_fuzzer_" + std::to_string(getpid()));
    std::filesystem::create_directories(directory / "metadata");
    (void)std::atexit([]
    {
        std::error_code ec;
        std::filesystem::remove_all(directory, ec);
    });

    const String root = directory.string();
    list_path = (directory / "metadata" / "snap.avro").string();
    object_storage = std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings("iceberg_manifest_fuzzer", root, /* read_only_ */ false));
    list_components.emplace(Iceberg::PersistentTableComponents{
        .schema_processor = std::make_shared<Iceberg::IcebergSchemaProcessor>(),
        .metadata_cache = nullptr,
        .format_version = 2,
        .table_location = root,
        .metadata_compression_method = CompressionMethod::None,
        .table_path = root,
        .table_uuid = std::nullopt,
        .path_resolver = Iceberg::IcebergPathResolver(
            root, root, Iceberg::BlobStorageDescription{.type_name = "local", .namespace_name = "", .allow_foreign_namespaces = false}),
        .table_root_was_derived = false,
    });
    logger = getLogger("IcebergManifestFuzzer");
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    try
    {
        ReadBufferFromMemory in(data, size);
        String json;
        String list;
        String name;
        readStringBinary(json, in, 1 << 20);
        readStringBinary(list, in, 1 << 20);
        readStringBinary(name, in, 4096);
        String manifest(reinterpret_cast<const char *>(data) + in.count(), size - in.count());

        auto opened = Iceberg::openIcebergMetadata(json);
        if (!opened || !opened->current_snapshot)
            return 0;
        const auto & snapshot = opened->current_snapshot;

        ManifestFileCacheKeys keys;
        if (snapshot->has(Iceberg::f_manifest_list))
        {
            {
                WriteBufferFromFile out(list_path);
                out.write(list.data(), list.size());
                out.finalize();
            }
            /// The fuzzed manifest list is a local file inside the table directory, so no external storage is created.
            ExternalStorageCache external_storages;
            keys = Iceberg::getManifestList(
                object_storage, *list_components, context, Iceberg::IcebergPathFromMetadata::deserialize(list_path), logger,
                external_storages);

            std::unordered_set<Int32> spec_ids;
            if (const auto partition_specs = Iceberg::tryGetPartitionSpecs(opened->metadata))
                for (UInt32 i = 0; i < partition_specs->size(); ++i)
                    if (const auto spec = partition_specs->getObject(i); spec && spec->has(Iceberg::f_spec_id))
                        spec_ids.insert(spec->getValue<Int32>(Iceberg::f_spec_id));
            for (const auto & key : keys)
                if (!spec_ids.contains(key.partition_spec_id))
                    return 0;
        }
        else
        {
            keys = Iceberg::getEmbeddedManifests(snapshot);
        }

        Iceberg::finishIcebergMetadata(*opened, context);

        const auto key = std::ranges::find_if(keys, [&](const ManifestFileCacheKey & entry)
        {
            const auto & path = entry.manifest_file_path.serialize();
            return path == name || path.ends_with("/" + name);
        });
        if (key == keys.end())
            return 0;

        (void)opened->path_resolver.resolve(key->manifest_file_path);
        const Iceberg::PersistentTableComponents components{
            .schema_processor = opened->schema_processor,
            .metadata_cache = nullptr,
            .format_version = opened->format_version,
            .table_location = opened->location,
            .metadata_compression_method = CompressionMethod::None,
            .table_path = Iceberg::FuzzedTable::table_path,
            .table_uuid = std::nullopt,
            .path_resolver = opened->path_resolver,
            .table_root_was_derived = false,
        };
        const auto manifest_file
            = Iceberg::ManifestFileCacheableInfo::fromBytes(std::move(manifest), key->manifest_file_path, getFormatSettings(context));
        (void)Iceberg::getManifestFileEntriesHandle(
            manifest_file, components, context, *key, opened->schema_id, opened->format_version, opened->legacy_schema_scope,
            Iceberg::tryGetPartitionSpecs(opened->metadata));
    }
    catch (...)
    {
        /// Malformed metadata is rejected with an exception. A logical error is a bug of the reader.
        if (getCurrentExceptionCode() == ErrorCodes::LOGICAL_ERROR)
            throw;
    }

    return 0;
}
