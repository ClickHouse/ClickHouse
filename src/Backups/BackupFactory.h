#pragma once

#include "config.h"

#include <memory>
#include <optional>
#include <unordered_map>
#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessType.h>
#include <Backups/BackupDataFileNameGeneratorType.h>
#include <Backups/BackupInfo.h>
#if CLICKHOUSE_CLOUD
#include <Backups/BackupResumeParams.h>
#endif
#include <Backups/IBackup.h>
#include <Interpreters/SecretArgumentsSpec.h>
#include <Core/Types.h>
#include <IO/ReadSettings.h>
#include <IO/WriteSettings.h>
#include <Parsers/IAST_fwd.h>
#include <boost/noncopyable.hpp>


namespace DB
{
class IBackupCoordination;
struct BaseBackupChain;
class Context;
using ContextPtr = std::shared_ptr<const Context>;

/// Factory for implementations of the IBackup interface.
class BackupFactory : boost::noncopyable
{
public:
    using OpenMode = IBackup::OpenMode;

    struct CreateParams
    {
        OpenMode open_mode = OpenMode::WRITE;
        BackupInfo backup_info;
        std::optional<BackupInfo> base_backup_info;
        /// Shared by the backups of a chain of base backups being read, see `BackupImpl::getBaseBackupUnlocked`.
        std::shared_ptr<BaseBackupChain> base_backup_chain;
        String compression_method;
        int compression_level = -1;
        String password;
        String s3_storage_class;
        ContextPtr context;
        bool is_internal_backup = false;
        bool is_lightweight_snapshot = false;
        /// See BackupSettings::backup_use_packed_format.
        bool backup_use_packed_format = false;
        BackupDataFileNameGeneratorType data_file_name_generator = BackupDataFileNameGeneratorType::FirstFileName;
        std::shared_ptr<IBackupCoordination> backup_coordination;
        std::optional<UUID> backup_uuid;
        String backup_id;
        bool deduplicate_files = true;
        bool fsync_backup_files = true;
        bool allow_s3_native_copy = true;
        bool allow_azure_native_copy = true;
        bool use_same_s3_credentials_for_base_backup = false;
        bool use_same_password_for_base_backup = false;
        bool azure_attempt_to_create_container = true;
        /// The backup is opened as the base of a backup being written. Such a base is only asked whether it has a file
        /// with a given name, or with a given size and checksum, and for the size and checksum of a file. So it doesn't
        /// keep the rest of the information about its files, and can't be read from.
        bool for_file_lookups_only = false;
        /// Download each pack of a packed backup on object storage once, into a temporary file kept until the pack's
        /// last expected read. Off for a reader that lives as long as a `Backup` database. A base backup inherits it.
        bool download_packs = true;
        ReadSettings read_settings;
        WriteSettings write_settings;
#if CLICKHOUSE_CLOUD
        /// Set only when this attempt continues an interrupted one; see `BackupResumer`.
        std::optional<BackupResumeParams> resume;
#endif

        [[nodiscard]] CreateParams getCreateParamsForBaseBackup(BackupInfo base_backup_info_, String old_password) const;
    };

    static BackupFactory & instance();

    /// Creates a new backup or opens it.
    [[nodiscard]] BackupMutablePtr createBackup(const CreateParams & params) const;

    /// Returns a versioned, credential-free identity of the effective backup location.
    /// Named collections must be frozen first so identity generation and backup creation
    /// observe the same collection state.
    [[nodiscard]] String getDestinationIdentity(const BackupInfo & backup_info, ContextPtr context) const;

    /// The SOURCES grant required to open `backup_info` in `open_mode`, as declared by its engine.
    struct SourceAccessTarget
    {
        AccessTypeObjects::Source source;
        /// The URI to match regex-filtered grants against. Empty means a whole-source grant is required.
        String uri;
        AccessFlags flags;
    };

    /// `std::nullopt` for engines with no external location (`Memory`, `Null`).
    using SourceAccessFn
        = std::function<std::optional<SourceAccessTarget>(const BackupInfo &, ContextPtr, IBackup::OpenMode)>;

    /// Performs no I/O, so it is also callable as a preflight before a query is distributed or a
    /// database is created.
    void checkSourceAccess(const BackupInfo & backup_info, ContextPtr context, OpenMode open_mode) const;

    /// Throws if `backup_info` is a remote source and the current user may not use remote sources,
    /// see `ContextAccess::checkRemoteSourcesAllowed`. Unlike `checkSourceAccess`, it does not require the `SOURCES` grant.
    /// Performs no I/O.
    void checkRemoteSourcesAllowed(const BackupInfo & backup_info, ContextPtr context, OpenMode open_mode) const;

    /// A location named by a backup's metadata and read with the backup's credentials is authorized on the whole `source`,
    /// and as an override of `location_keys` under the engine's `spec` when the backup is opened through a named collection.
    /// A context with no user (a host of `ON CLUSTER`) checks only the override lock: the initiator checked the grants as the user.
    static void checkSourceAccessForMetadataLocation(
        const ContextPtr & context,
        AccessTypeObjects::Source source,
        const NamedCollectionPtr & collection,
        const Strings & location_keys,
        const SecretArgumentsSpec & spec);

    /// Rejects what a locator from a new query may not have, e.g. user information in an S3 URL. A locator stored before
    /// (a `Backup` database, the base backup named in the metadata of a backup) is not checked: it must still open.
    void checkNewLocator(const BackupInfo & backup_info, ContextPtr context) const;

    using CreatorFn = std::function<BackupMutablePtr(const CreateParams & params)>;
    using DestinationIdentityFn = std::function<Strings(const BackupInfo & backup_info, ContextPtr context)>;
    using NewLocatorCheckFn = std::function<void(const BackupInfo & backup_info, ContextPtr context)>;
    void registerBackupEngine(
        const String & engine_name,
        const CreatorFn & creator_fn,
        const DestinationIdentityFn & destination_identity_fn,
        const SourceAccessFn & source_access_fn,
        SecretArgumentsSpec secret_arguments,
        const NewLocatorCheckFn & new_locator_check_fn = {});

    [[nodiscard]] const SecretArgumentsSpec * tryGetSecretArgumentsSpec(const String & engine_name) const;

private:
    struct RegisteredEngine
    {
        CreatorFn creator;
        DestinationIdentityFn destination_identity;
        SourceAccessFn source_access;
        SecretArgumentsSpec secret_arguments;
        NewLocatorCheckFn new_locator_check;
    };

    BackupFactory();

    std::unordered_map<String, RegisteredEngine> engines;
};

/// A backup engine whose locator names a destination with no credential in it, taking `arity` arguments.
SecretArgumentsSpec credentialFreeBackupSecretArguments(size_t arity);

}
