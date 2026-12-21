#pragma once

#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/DOM/AutoPtr.h>
#include <Poco/Util/XMLConfiguration.h>
#include <Parsers/IAST_fwd.h>
#include <base/types.h>
#include <Interpreters/Context_fwd.h>

#include <optional>

namespace DB
{

using DiskConfigurationPtr = Poco::AutoPtr<Poco::Util::AbstractConfiguration>;

/**
 * Transform a list of pairs ( key1=value1, key2=value2, ... ), where keys and values are ASTLiteral or ASTIdentifier
 * into
 * <disk>
 *     <key1>value1</key1>
 *     <key2>value2</key2>
 *     ...
 * </disk>
 *
 * Used in case disk configuration is passed via AST when creating
 * a disk object on-the-fly without any configuration file.
 *
 * The values are taken as they are written: `include`, `from_env` and `from_zk` are not supported
 * in the configuration of such a disk, and a definition that uses them is refused.
 */
DiskConfigurationPtr getDiskConfigurationFromAST(const ASTs & disk_args, ContextPtr context);

/// The value of an argument `key = value` of a disk function, as the disk configuration stores it: a literal, or an
/// identifier whose name is the value. `tryGet...` returns `nullopt` for another expression, `get...` throws `BAD_ARGUMENTS`.
std::optional<String> tryGetDiskFunctionArgumentValue(const ASTPtr & value);
String getDiskFunctionArgumentValue(const ASTPtr & value);

/// The named collection that a cache disk takes its settings from (`cache_name`), or an empty string if none.
String getCacheNameOfDisk(const Poco::Util::AbstractConfiguration & config, const String & config_prefix);

/// What the credential check of a disk definition (`getDiskConfigurationFromASTImpl`) found.
struct DynamicS3DiskCredentialInfo
{
    /// The check decided the disk must be loaded anonymously (see `forceAnonymousS3DiskConfig`).
    bool load_anonymously = false;
    /// The check exempted this disk from the restriction (e.g. a server-internal `system`-database disk, or a
    /// persisted `_server_credentials_allowed` marker).
    bool restriction_exempt = false;
    /// On a fresh create the check reads the disk as relying on server-managed credentials and the session opted
    /// in, so a `_server_credentials_allowed` marker in the stored definition is a candidate. The marker is
    /// honored (only) on later metadata loads, so the disk keeps working across restart without re-opting in.
    /// Before writing it the caller must confirm the candidate against the configuration the disk is built from
    /// with `resolvedDiskConfigReliesOnServerCredentials`: this flag takes a disk for an S3 or GCS one if either
    /// its `type` or its `object_storage_type` says so, while the backend is selected by `object_storage_type`
    /// whenever it is present.
    bool may_persist_server_credentials_allowance = false;
    /// The disk is built with server-managed S3 or native GCS credentials.
    bool uses_server_credentials = false;
    /// The safe credential forms of the definition; the auth mode of the configuration the disk is built from
    /// (which `forceAnonymousS3DiskConfig` may have changed) is validated against these.
    bool ast_has_explicit_key_pair = false;                 /// `access_key_id` + `secret_access_key`
    bool ast_has_no_sign_request = false;                   /// `no_sign_request`
    bool ast_has_use_environment_credentials_off = false;   /// `use_environment_credentials = 0`, no `role_arn`
    bool ast_has_explicit_gcp_adc = false;                  /// complete Google ADC triple or service account key

    bool for_system_database = false;                       /// server-internal disk, exempt like the AST-level GCS checks
};

/// The same as above function, but return XML::Document for easier modification of result configuration.
///
/// The server-managed S3 credential restriction is applied even when `is_loading_from_existing_metadata` is true
/// (loading from existing metadata — server restart, force-restore, or `UNDROP TABLE`). Its outcome is reported
/// through `*info`; the caller must call `forceAnonymousS3DiskConfig` when `info->load_anonymously`.
///
/// `stored_definition`: the definition was read from the metadata the server stored for the table (short `ATTACH`).
/// Like `is_loading_from_existing_metadata`, it allows a repeated key that a definition stored by an older version
/// may have, but it does not skip the other restrictions.
[[ maybe_unused ]] Poco::AutoPtr<Poco::XML::Document> getDiskConfigurationFromASTImpl(
    const ASTs & disk_args,
    ContextPtr context,
    bool is_loading_from_existing_metadata = false,
    DynamicS3DiskCredentialInfo * info = nullptr,
    bool for_system_database = false,
    bool stored_definition = false);

/// Rewrite a dynamic disk configuration so its S3 client is built anonymously (see `getDiskConfigurationFromASTImpl`).
void forceAnonymousS3DiskConfig(Poco::Util::AbstractConfiguration & config);

/// The checks of a native GCS disk that need the backend the object storage factory selects (`object_storage_type`,
/// and `type` only without it), which the checks of the AST only approximate: the experimental feature gate, and
/// `service_account_key_file` (a server-side file read) as a second line of defence. A wrapper of a native GCS disk
/// that another session created with server-managed credentials is refused as well.
void validateResolvedGCSDiskCredentials(
    const Poco::Util::AbstractConfiguration & config,
    ContextPtr context,
    bool is_loading_from_existing_metadata,
    const DynamicS3DiskCredentialInfo & info,
    bool stored_definition = false);

/// Whether the configuration the disk is built from really describes a backend that the user-query credential
/// restriction would refuse: an S3 backend whose credentials the SQL definition did not prove explicit, or a native
/// GCS backend that falls back to Application Default Credentials.
///
/// This is what decides whether a fresh create earns a persisted `_server_credentials_allowed` marker. The answer
/// of the AST check cannot: `disk(type = s3, object_storage_type = local_blob_storage, ...)` is treated as S3
/// there, which is the right call for *refusing* a create but not for *granting* a durable exemption to a disk
/// whose backend is neither S3 nor GCS.
bool resolvedDiskConfigReliesOnServerCredentials(
    const Poco::Util::AbstractConfiguration & config, const DynamicS3DiskCredentialInfo & info);
/// Persisted in the stored definition of a dynamic S3 disk created with `s3_allow_server_credentials_in_user_queries`.
inline constexpr auto S3_SERVER_CREDENTIALS_MARKER = "_server_credentials_allowed";

/// Persisted in the stored definition of a dynamic Azure disk created with `s3_allow_server_credentials_in_user_queries`.
inline constexpr auto AZURE_SERVER_CREDENTIALS_MARKER = "_azure_server_credentials_allowed";

/// Whether a dynamic disk configuration has an Azure backend that authenticates with the server's own identity.
bool azureDiskUsesServerIdentity(const Poco::Util::AbstractConfiguration & config);

/// Whether the root of a dynamic disk configuration carries `AZURE_SERVER_CREDENTIALS_MARKER`.
bool hasAzureServerCredentialsMarker(const Poco::Util::AbstractConfiguration & config);

/// Refuse a dynamic Azure disk that resolves to the server's own identity, unless loading from existing metadata
/// with `s3_load_table_anonymously_if_credentials_restricted`. Run on every resolution, because a disk already
/// created by a session with the opt-in is reused without building its object storage again. A disk loaded from
/// existing metadata with `AZURE_SERVER_CREDENTIALS_MARKER`, or of a `system` table with
/// `s3_allow_server_credentials_for_system_table_disks`, is exempt; the decision is written to the marker in `config`.
void validateResolvedAzureDiskCredentials(
    Poco::Util::AbstractConfiguration & config, ContextPtr context, bool is_loading_from_existing_metadata, bool for_system_database);

/// Whether a dynamic disk may use the server's own credentials. The disk a wrapper names is not checked here.
bool diskUsesServerCredentials(const Poco::Util::AbstractConfiguration & config, const DynamicS3DiskCredentialInfo & info);

/*
 * A reverse function.
 */
[[ maybe_unused ]] ASTs convertDiskConfigurationToAST(const Poco::Util::AbstractConfiguration & configuration, const std::string & config_path);

}
