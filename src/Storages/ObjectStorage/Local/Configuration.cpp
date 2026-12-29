#include <base/pathToString.h>
#include <Core/Settings.h>
#include <Disks/IDisk.h>
#include <Disks/IVolume.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Storages/ObjectStorage/Local/Configuration.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Storages/ObjectStorage/Utils.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool engine_file_skip_empty_files;
    extern const SettingsBool engine_file_truncate_on_insert;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsBool schema_inference_use_cache_for_file;
}

namespace ErrorCodes
{
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int BAD_ARGUMENTS;
extern const int PATH_ACCESS_DENIED;
}

static constexpr std::array<std::string_view, 5> named_collection_keys
    = {"path", "format", "compression_method", "compression", "structure"};

void LocalStorageParsedArguments::fromNamedCollection(const NamedCollection & collection, ContextPtr)
{
    path = collection.get<String>("path");
    format = collection.getOrDefault<String>("format", "auto");
    if (collection.hasAny({"compression_method", "compression"}))
    {
        compression_method = collection.getOrDefault<String>("compression_method", collection.getOrDefault<String>("compression", "auto"));
        compression_method_user_provided = true;
    }
    structure = collection.getOrDefault<String>("structure", "auto");
}

void LocalStorageParsedArguments::fromDisk(DiskPtr disk, ASTs & args, ContextPtr context, bool with_structure)
{
    ParseFromDiskResult parsing_result = parseFromDisk(args, with_structure, context, disk->getPath());

    if (parsing_result.format.has_value())
        format = *parsing_result.format;
    if (parsing_result.compression_method.has_value())
        compression_method = *parsing_result.compression_method;
    if (parsing_result.structure.has_value())
        structure = *parsing_result.structure;
    path_suffix = parsing_result.path_suffix;
}

ObjectStoragePtr StorageLocalConfiguration::createObjectStorage(
    ContextPtr context, bool /* is_readonly */, CredentialsConfigurationCallback /*refresh_credentials_callback*/)
{
    String path_prefix;
    if (context->getApplicationType() == Context::ApplicationType::LOCAL)
    {
        path_prefix = "/";
    }
    else
    {
        chassert(context->getApplicationType() == Context::ApplicationType::SERVER);

        /// `LocalObjectStorage` reads and writes through the host filesystem namespace and its
        /// constructor eagerly creates the key prefix directory. With a non-plain-local
        /// `user_files_policy` disk (e.g. `s3_plain` or `DiskEncrypted`), `getUserFilesPath` is
        /// that disk's metadata root or object-key prefix rather than a usable host directory,
        /// so such a setup is not supported. Reject before constructing the backend, otherwise
        /// an unsupported configuration would still mutate the local filesystem before failing.
        if (auto user_files_volume = context->getUserFilesVolume())
        {
            for (const auto & disk : user_files_volume->getDisks())
            {
                if (!isPlainLocalDisk(*disk))
                    throw Exception(
                        ErrorCodes::PATH_ACCESS_DENIED,
                        "Local object storage access is not supported with non-plain-local `user_files_policy` disks "
                        "(disk `{}` is not a plain local filesystem disk)",
                        disk->getName());
            }
        }

        path_prefix = context->getUserFilesPath();
        if (path_prefix.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "User files path is not properly set, cannot use LocalObjectStorage in this server configuration at all");
    }
    return std::make_shared<LocalObjectStorage>(LocalObjectStorageSettings(disk_name, path_prefix, /* read_only */ false));
}

void LocalStorageParsedArguments::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    if (args.empty() || args.size() > LocalStorageParsedArguments::getMaxNumberOfArguments(with_structure))
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Storage Local requires 1 to {} arguments. All supported signatures:\n{}",
            LocalStorageParsedArguments::getMaxNumberOfArguments(with_structure),
            LocalStorageParsedArguments::getSignatures(with_structure));

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    path = checkAndGetLiteralArgument<String>(args[0], "path");

    if (args.size() > 1)
    {
        format = checkAndGetLiteralArgument<String>(args[1], "format_name");
    }

    if (with_structure)
    {
        if (args.size() > 2)
        {
            structure = checkAndGetLiteralArgument<String>(args[2], "structure");
        }
        if (args.size() > 3)
        {
            compression_method = checkAndGetLiteralArgument<String>(args[3], "compression_method");
            compression_method_user_provided = true;
        }
    }
    else if (args.size() > 2)
    {
        compression_method = checkAndGetLiteralArgument<String>(args[2], "compression_method");
        compression_method_user_provided = true;
    }
}

StorageObjectStorageQuerySettings StorageLocalConfiguration::getQuerySettings(const ContextPtr & context) const
{
    const auto & settings = context->getSettingsRef();
    return StorageObjectStorageQuerySettings{
        .truncate_on_insert = settings[Setting::engine_file_truncate_on_insert],
        .create_new_file_on_insert = false,
        .schema_inference_use_cache = settings[Setting::schema_inference_use_cache_for_file],
        .schema_inference_mode = settings[Setting::schema_inference_mode],
        .skip_empty_files = settings[Setting::engine_file_skip_empty_files],
        .list_object_keys_size = 0,
        .throw_on_zero_files_match = false,
        .ignore_non_existent_file = false,
        .skip_hidden_files = false};
}

void StorageLocalConfiguration::initializeFromParsedArguments(const LocalStorageParsedArguments & parsed_arguments)
{
    StorageObjectStorageConfiguration::initializeFromParsedArguments(parsed_arguments);
    path = parsed_arguments.path;
}

void StorageLocalConfiguration::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    LocalStorageParsedArguments parsed_arguments;
    parsed_arguments.fromAST(args, context, with_structure);
    initializeFromParsedArguments(parsed_arguments);
    setPaths({path});
}
void StorageLocalConfiguration::fromDisk(const String & disk_name_, ASTs & args, ContextPtr context, bool with_structure)
{
    disk_name = disk_name_;
    LocalStorageParsedArguments parsed_arguments;
    auto disk = context->getDisk(disk_name_);
    parsed_arguments.fromDisk(disk, args, context, with_structure);
    fs::path root = disk->getPath();
    fs::path suffix = parsed_arguments.path_suffix;
    initializeFromParsedArguments(parsed_arguments);
    path = pathToGenericString(root / suffix);
    setPathForRead(path);
    setPaths({path});
}

void StorageLocalConfiguration::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    /// A stored definition keeps loading with the keys it was created with.
    if (!is_replayed_definition && !arguments_from_stored_definition)
        validateNamedCollectionOverrides(collection, named_collection_keys, context);

    LocalStorageParsedArguments parsed_arguments;
    parsed_arguments.fromNamedCollection(collection, context);
    initializeFromParsedArguments(parsed_arguments);
    setPaths({path});
}
}
