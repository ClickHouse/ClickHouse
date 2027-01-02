#include <Backups/BackupFactory.h>
#include <Access/ContextAccess.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Interpreters/Context.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <TableFunctions/ITableFunction.h>
#include <Common/Exception.h>

#include <fmt/format.h>

#include <iterator>


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int BACKUP_ENGINE_NOT_FOUND;
    extern const int LOGICAL_ERROR;
}

namespace
{
    void appendIdentityComponent(String & identity, std::string_view component)
    {
        fmt::format_to(std::back_inserter(identity), ":{}:{}", component.size(), component);
    }
}


BackupFactory::CreateParams BackupFactory::CreateParams::getCreateParamsForBaseBackup(BackupInfo base_backup_info_, String old_password) const
{
    CreateParams read_params;
    read_params.open_mode = OpenMode::READ;
    read_params.backup_info = std::move(base_backup_info_);
    read_params.context = context;
    read_params.is_internal_backup = is_internal_backup;
    read_params.download_packs = download_packs;
    read_params.allow_s3_native_copy = allow_s3_native_copy;
    read_params.allow_azure_native_copy = allow_azure_native_copy;
    read_params.use_same_s3_credentials_for_base_backup = use_same_s3_credentials_for_base_backup;
    read_params.use_same_password_for_base_backup = use_same_password_for_base_backup;
    if (read_params.use_same_password_for_base_backup)
        read_params.password = std::move(old_password);
    return read_params;
}

BackupFactory & BackupFactory::instance()
{
    static BackupFactory the_instance;
    return the_instance;
}

void BackupFactory::checkSourceAccess(const BackupInfo & backup_info, ContextPtr context, OpenMode open_mode) const
{
    const String & engine_name = backup_info.backup_engine_name;
    auto it = engines.find(engine_name);
    if (it == engines.end())
        throw Exception(ErrorCodes::BACKUP_ENGINE_NOT_FOUND, "Not found backup engine '{}'", engine_name);

    if (!it->second.source_access)
        return;

    if (auto target = it->second.source_access(backup_info, context, open_mode))
        ITableFunction::checkSourceAccessForURI(context, target->flags, target->source, target->uri);
}

void BackupFactory::checkRemoteSourcesAllowed(const BackupInfo & backup_info, ContextPtr context, OpenMode open_mode) const
{
    const String & engine_name = backup_info.backup_engine_name;
    auto it = engines.find(engine_name);
    if (it == engines.end())
        throw Exception(ErrorCodes::BACKUP_ENGINE_NOT_FOUND, "Not found backup engine '{}'", engine_name);

    if (!it->second.source_access)
        return;

    if (auto target = it->second.source_access(backup_info, context, open_mode); target && ContextAccess::isRemoteSource(target->source))
        context->getAccess()->checkRemoteSourcesAllowed();
}

void BackupFactory::checkNewLocator(const BackupInfo & backup_info, ContextPtr context) const
{
    auto it = engines.find(backup_info.backup_engine_name);
    if (it == engines.end())
        throw Exception(ErrorCodes::BACKUP_ENGINE_NOT_FOUND, "Not found backup engine '{}'", backup_info.backup_engine_name);

    if (it->second.new_locator_check)
        it->second.new_locator_check(backup_info, context);
}

void BackupFactory::checkSourceAccessForMetadataLocation(
    const ContextPtr & context,
    AccessTypeObjects::Source source,
    const NamedCollectionPtr & collection,
    const Strings & location_keys,
    const SecretArgumentsSpec & spec)
{
    if (collection)
    {
        for (const auto & key : location_keys)
        {
            if (context->getUserID())
                checkNamedCollectionOverride(*collection, key, context, spec);
            else
                checkNamedCollectionOverrideLock(*collection, key);
        }
    }
    ITableFunction::checkSourceAccessForURI(context, AccessType::READ, source, "");
}

BackupMutablePtr BackupFactory::createBackup(const CreateParams & params) const
{
    const String & engine_name = params.backup_info.backup_engine_name;
    auto it = engines.find(engine_name);
    if (it == engines.end())
        throw Exception(ErrorCodes::BACKUP_ENGINE_NOT_FOUND, "Not found backup engine '{}'", engine_name);

    /// Authorize the location before the creator does any network or filesystem I/O.
    checkSourceAccess(params.backup_info, params.context, params.open_mode);

    return it->second.creator(params);
}

String BackupFactory::getDestinationIdentity(const BackupInfo & backup_info, ContextPtr context) const
{
    if (!context)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Context is required to identify a backup destination");
    if (!backup_info.id_arg.empty() && !backup_info.frozen_named_collection)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Named collection '{}' must be frozen before identifying a backup destination",
            backup_info.id_arg);

    const String & engine_name = backup_info.backup_engine_name;
    auto it = engines.find(engine_name);
    if (it == engines.end())
        throw Exception(ErrorCodes::BACKUP_ENGINE_NOT_FOUND, "Not found backup engine '{}'", engine_name);

    String identity = "backup-destination-v1";
    appendIdentityComponent(identity, engine_name);
    for (const auto & component : it->second.destination_identity(backup_info, context))
        appendIdentityComponent(identity, component);
    return identity;
}

void BackupFactory::registerBackupEngine(
    const String & engine_name,
    const CreatorFn & creator_fn,
    const DestinationIdentityFn & destination_identity_fn,
    const SourceAccessFn & source_access_fn,
    SecretArgumentsSpec secret_arguments,
    const NewLocatorCheckFn & new_locator_check_fn)
{
    if (engines.contains(engine_name))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup engine '{}' was registered twice", engine_name);
    engines.emplace(
        engine_name,
        RegisteredEngine{creator_fn, destination_identity_fn, source_access_fn, std::move(secret_arguments), new_locator_check_fn});
}

const SecretArgumentsSpec * BackupFactory::tryGetSecretArgumentsSpec(const String & engine_name) const
{
    auto it = engines.find(engine_name);
    return it == engines.end() ? nullptr : &it->second.secret_arguments;
}

SecretArgumentsSpec credentialFreeBackupSecretArguments(size_t arity)
{
    return {.custom = [arity](FunctionSecretArgumentsFinder & finder)
    {
        /// An engine that takes fewer arguments rejects the rest only after the statement has been formatted
        /// for logging, so the count has to be checked here too. Each of these reads every argument of its own
        /// as a string, so another shape - an array among them - is read by none of them and can carry a string
        /// of its own. Anything else (an override, a nested map, a surplus slot) can carry a credential.
        const auto & arguments = *finder.function->arguments;
        bool credential_free = arguments.size() == arity;
        for (size_t i = 0; credential_free && i < arity; ++i)
            credential_free = arguments.at(i)->tryGetString(nullptr, /* allow_identifier= */ false);
        if (!credential_free)
            finder.maskEveryArgument();
    }};
}

void registerBackupEnginesFileAndDisk(BackupFactory &);
void registerBackupEngineMemory(BackupFactory &);
void registerBackupEngineNull(BackupFactory &);
void registerBackupEngineS3(BackupFactory &);
void registerBackupEngineAzureBlobStorage(BackupFactory &);

void registerBackupEngines(BackupFactory & factory);

void registerBackupEngines(BackupFactory & factory)
{
    registerBackupEnginesFileAndDisk(factory);
    registerBackupEngineMemory(factory);
    registerBackupEngineNull(factory);
    registerBackupEngineS3(factory);
    registerBackupEngineAzureBlobStorage(factory);
}

BackupFactory::BackupFactory()
{
    registerBackupEngines(*this);
}

}
