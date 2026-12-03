#pragma once

#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/DOM/AutoPtr.h>
#include <Poco/Util/XMLConfiguration.h>
#include <Parsers/IAST_fwd.h>
#include <base/types.h>
#include <Interpreters/Context_fwd.h>

#include <optional>
#include <unordered_map>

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
 */
DiskConfigurationPtr getDiskConfigurationFromAST(const ASTs & disk_args, ContextPtr context);

/// The value of an argument `key = value` of a disk function, as the disk configuration stores it: a literal, or an
/// identifier whose name is the value. `tryGet...` returns `nullopt` for another expression, `get...` throws `BAD_ARGUMENTS`.
std::optional<String> tryGetDiskFunctionArgumentValue(const ASTPtr & value);
String getDiskFunctionArgumentValue(const ASTPtr & value);

/// The named collection that a cache disk takes its settings from (`cache_name`), or an empty string if none.
String getCacheNameOfDisk(const Poco::Util::AbstractConfiguration & config, const String & config_prefix);

/// What the pre-resolution (AST-level) credential check found, to finish the check once `include` is resolved.
struct DynamicS3DiskCredentialInfo
{
    /// The pre-resolution check decided the disk must be loaded anonymously (see `forceAnonymousS3DiskConfig`).
    bool load_anonymously = false;
    /// The AST used `include`, so the resolved credentials' provenance cannot be trusted.
    bool has_include = false;
    /// The disk backend type comes from `from_env` or `from_zk`, so its S3 credential check must run after
    /// substitutions are resolved. This prevents the conservative pre-resolution S3 check from rejecting a
    /// native GCS disk that has safe native credentials.
    bool has_indirect_backend_type = false;
    /// The pre-resolution check exempted this disk from the restriction (e.g. a server-internal
    /// `system`-database disk, or a persisted `_server_credentials_allowed` marker), so the post-`include`
    /// re-check must not re-apply it.
    bool restriction_exempt = false;
    /// On a fresh create the pre-resolution check reads the disk as relying on server-managed credentials and
    /// the session opted in, so a `_server_credentials_allowed` marker in the stored definition is a candidate.
    /// The marker is honored (only) on later metadata loads, so the disk keeps working across restart without
    /// re-opting in. Before writing it the caller must confirm the candidate against the resolved configuration
    /// with `resolvedDiskConfigReliesOnServerCredentials`: this flag is derived from a conservative guess that
    /// treats an `include` or an indirect backend type as potentially S3/GCS. Such a disk is always a candidate,
    /// even with an anonymous literal root, because the substitution can add a `locations.<name>` child that
    /// relies on server credentials.
    bool may_persist_server_credentials_allowance = false;
    /// The disk is built with server-managed S3 or native GCS credentials.
    bool uses_server_credentials = false;
    /// The safe credential forms the AST itself supplied with literal values; the resolved auth mode is
    /// validated against these.
    bool ast_has_explicit_key_pair = false;                 /// literal `access_key_id` + `secret_access_key`
    bool ast_has_no_sign_request = false;                   /// literal `no_sign_request`
    bool ast_has_use_environment_credentials_off = false;   /// literal `use_environment_credentials = 0`, no `role_arn`
    bool ast_has_explicit_gcp_adc = false;                  /// complete literal Google ADC triple or service account key

    bool for_system_database = false;                       /// server-internal disk, exempt like the AST-level GCS checks
    /// For the post-`include` GCS re-check (`validateResolvedGCSDiskCredentials`): the literal value the AST
    /// itself supplied for each native GCS credential field, by field name. The *value* is kept rather than a
    /// "the AST had this field" flag, because knowing only that the AST carried some literal
    /// `service_account_key` does not say which one the resolved configuration reads: `doIncludesRecursive`
    /// inserts the included children before the `<include>` node and `Poco::Util::XMLConfiguration` resolves
    /// duplicate siblings to the first one, so an included key of the same name shadows the literal whenever
    /// `include` precedes it in the SQL definition. A resolved field that does not match the literal came from
    /// the included (server-side) configuration, i.e. it is server-managed auth material.
    std::unordered_map<String, String> ast_gcs_credentials;
    /// Literal native GCS authentication headers supplied by the SQL AST, by their name in the resolved configuration
    /// (`header`, `header[1]`, ... for repeated ones). The post-`include` validation
    /// compares these with the resolved configuration so an unrelated `include` does not reject them.
    std::unordered_map<String, String> ast_gcs_headers;
    /// The SQL AST supplied a `header` or `access_header` through `from_env`/`from_zk`. The placeholder resolves
    /// on the server, so the pre-resolution check reads such a native GCS disk as relying on server-managed auth;
    /// `resolvedDiskConfigReliesOnServerCredentials` must agree, or the disk is not marked and fails to reload.
    bool ast_has_indirect_gcs_header = false;
};

/// The same as above function, but return XML::Document for easier modification of result configuration.
/// When `is_loading_from_existing_metadata` is true (loading from existing metadata — server restart,
/// force-restore, or `UNDROP TABLE`), the `dynamic_disk_allow_*` restrictions are skipped because the disk
/// configuration was already validated when the object was originally created. User-initiated `ATTACH TABLE`
/// / `ATTACH DATABASE` queries pass false so those restrictions apply.
///
/// The server-managed S3 credential restriction is applied even on metadata load. The pre-resolution outcome
/// is reported through `*info`; after resolving `include`, the caller must call `forceAnonymousS3DiskConfig`
/// (when `info->load_anonymously`) or `validateResolvedS3DiskCredentials`.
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

/// As `forceAnonymousS3DiskConfig`, but for a single backend selected by `prefix` (empty for the disk root, or
/// `locations.<name>.` for one child of a multi-location `DiskObjectStorage`).
void forceAnonymousS3DiskConfigAtPrefix(Poco::Util::AbstractConfiguration & config, const String & prefix);

/// Re-apply the credential restriction after `include` is resolved, so an `include` cannot inject an S3
/// backend with server-managed auth past the pre-resolution check. Throws `ACCESS_DENIED`, or forces the disk
/// anonymous when loading from existing metadata (see `s3_load_table_anonymously_if_credentials_restricted`).
void validateResolvedS3DiskCredentials(Poco::Util::AbstractConfiguration & config, ContextPtr context, bool is_loading_from_existing_metadata, const DynamicS3DiskCredentialInfo & info);

/// Resolve the native GCS backend after `include`, `from_env`, and `from_zk` are processed. This enforces the
/// experimental feature gate on the actual backend, then re-applies GCS credential restrictions after `include`
/// so it cannot inject a `gcs` backend with `service_account_key_file` (a server-side file read),
/// server-managed credential fields, or authentication headers past the pre-resolution AST checks. Credential
/// fields and included headers are always rejected: a session-only credential opt-in cannot be persisted for
/// included values. The ADC check follows `s3_allow_server_credentials_in_user_queries` and throws
/// `ACCESS_DENIED` (fail-closed) when restricted.
void validateResolvedGCSDiskCredentials(
    const Poco::Util::AbstractConfiguration & config,
    ContextPtr context,
    bool is_loading_from_existing_metadata,
    const DynamicS3DiskCredentialInfo & info,
    bool stored_definition = false);

/// Whether the *resolved* configuration -- after `include`, `from_env` and `from_zk` are substituted -- really
/// describes a backend that the user-query credential restriction would refuse: an S3 backend whose credentials
/// the SQL definition did not prove explicit, or a native GCS backend that falls back to Application Default
/// Credentials. Checks the disk root and every `locations.<name>` child.
///
/// This is what decides whether a fresh create earns a persisted `_server_credentials_allowed` marker. The
/// pre-resolution answer cannot: `disk(include = 'foo')` and `disk(type = 'from_env BACKEND', ...)` are treated
/// as potentially S3/GCS there, which is the right call for *refusing* a create but not for *granting* a durable
/// exemption -- a disk whose include or environment value resolves to, say, a local backend would otherwise
/// store a grant that a later retargeting of that server-side value at `s3` or `gcs` would inherit for free.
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

/// Whether a resolved dynamic disk may use the server's own credentials on any of its backends (the root or any
/// `locations.<name>` child). The disk a wrapper names is not checked here.
bool diskUsesServerCredentials(const Poco::Util::AbstractConfiguration & config, const DynamicS3DiskCredentialInfo & info);

/*
 * A reverse function.
 */
[[ maybe_unused ]] ASTs convertDiskConfigurationToAST(const Poco::Util::AbstractConfiguration & configuration, const std::string & config_path);

}
