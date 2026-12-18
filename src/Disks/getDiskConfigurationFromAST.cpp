#include <Disks/getDiskConfigurationFromAST.h>

#include "config.h"

#include <Common/assert_cast.h>
#include <Common/FieldVisitorToString.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <Disks/DiskFactory.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/ReadOnlyDiskWrapper.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Poco/DOM/Document.h>
#include <Poco/DOM/Element.h>
#include <Poco/DOM/Text.h>
#include <Poco/NumberParser.h>
#include <Poco/String.h>
#include <Common/StringUtils.h>
#include <boost/algorithm/string/predicate.hpp>

#include <algorithm>
#include <optional>
#include <unordered_set>

#if USE_AZURE_BLOB_STORAGE
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#endif

#if USE_GOOGLE_CLOUD
#include <Disks/DiskObjectStorage/ObjectStorages/GCS/gcsSettings.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ACCESS_DENIED;
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsBool use_native_gcs;
}

namespace ServerSetting
{
    extern const ServerSettingsBool s3_load_table_anonymously_if_credentials_restricted;
    extern const ServerSettingsBool s3_allow_server_credentials_for_system_table_disks;
}

[[noreturn]] static void throwBadConfiguration(const std::string & message = "")
{
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Incorrect configuration{}. Example of expected configuration: `(type=s3 ...`)`",
        message.empty() ? "" : ": " + message);
}

std::optional<String> tryGetDiskFunctionArgumentValue(const ASTPtr & value)
{
    if (const auto * identifier = value->as<ASTIdentifier>())
        return identifier->name();
    if (const auto * literal = value->as<ASTLiteral>())
        return convertFieldToString(literal->value);
    return std::nullopt;
}

String getDiskFunctionArgumentValue(const ASTPtr & value)
{
    auto result = tryGetDiskFunctionArgumentValue(value);
    if (!result)
        throwBadConfiguration("expected values to be literals or identifiers");
    return std::move(*result);
}

String getCacheNameOfDisk(const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
{
    return config.getString(config_prefix + ".cache_name", "");
}

/// A Boolean value of a disk setting as the disk reads it (`Poco::Util::AbstractConfiguration::parseBool`):
/// an integer, or `true`, `yes`, `on`, `false`, `no`, `off` in any case. `std::nullopt` if it is not a Boolean,
/// in which case the disk does not accept the configuration.
static std::optional<bool> parseDiskConfigurationBool(std::string_view view)
{
    const std::string value(view);
    int number = 0;
    if (Poco::NumberParser::tryParse(value, number))
        return number != 0;
    for (const auto * true_value : {"true", "yes", "on"})
        if (Poco::icompare(value, true_value) == 0)
            return true;
    for (const auto * false_value : {"false", "no", "off"})
        if (Poco::icompare(value, false_value) == 0)
            return false;
    return std::nullopt;
}

Poco::AutoPtr<Poco::XML::Document> getDiskConfigurationFromASTImpl(
    const ASTs & disk_args,
    ContextPtr context,
    bool is_loading_from_existing_metadata,
    DynamicS3DiskCredentialInfo * info,
    bool for_system_database,
    bool stored_definition)
{
    if (disk_args.empty())
        throwBadConfiguration("expected non-empty list of arguments");

    Poco::AutoPtr<Poco::XML::Document> xml_document(new Poco::XML::Document());
    Poco::AutoPtr<Poco::XML::Element> root(xml_document->createElement("disk"));
    xml_document->appendChild(root);

    /// Track credential-related keys so a user-created S3 disk cannot resolve the server's own
    /// credentials. A restricted dynamic S3 disk must carry a complete explicit key pair or NOSIGN (and, for
    /// `gcp_oauth`, a complete explicit ADC triple); anything else would fall back to the server's
    /// environment / IMDS / instance-profile / AWS-config-file / GCP-metadata credentials.
    /// See Context::shouldRestrictUserQueryS3Credentials.
    ///
    /// `ObjectStorageFactory::create` selects the backend by `object_storage_type` whenever it is present and
    /// falls back to `type` only without it, for every disk type that uses the shared object storage creator.
    /// Here a disk counts as an S3 one, or as a native GCS one, if either of the two says so (e.g. `type = gcs`
    /// next to a non-GCS `object_storage_type`), which only makes the checks below stricter.
    bool is_s3_disk = false;
    bool is_gcs_disk = false;
    bool has_access_key_id = false;
    bool has_secret_access_key = false;
    bool has_no_sign_request = false;
    bool wants_gcp_oauth = false;
    bool has_google_adc_client_id = false;
    bool has_google_adc_client_secret = false;
    bool has_google_adc_refresh_token = false;
    bool has_google_service_account_key = false;
    bool use_environment_credentials_off = false;
    bool has_role_arn = false;
    /// A marker persisted in the stored definition when the disk was created with the credential opt-in (see
    /// the write side below); honored only on metadata load, so a user cannot self-grant on a fresh create.
    bool has_server_credentials_marker = false;
    bool has_service_account_key_file = false;
    /// Native GCS credential fields of the definition.
    bool has_gcs_service_account_key = false;
    bool has_gcs_access_token = false;

    /// The keys that the disks read as lists (all their occurrences): the headers of S3 disks and the keys of encrypted disks.
    /// None of them is used by the checks below.
    auto is_list_key = [](const std::string & k)
    {
        return k == "key" || k == "key_hex" || k == "key_aws" || k == "key_gcp" || k == "key_azure"
            || startsWith(k, "header") || startsWith(k, "access_header");
    };

    std::unordered_set<std::string> seen_keys;

    for (const auto & arg : disk_args)
    {
        const auto * setting_function = arg->as<const ASTFunction>();
        if (!setting_function || setting_function->name != "equals")
            throwBadConfiguration("expected configuration arguments as key=value pairs");

        const auto * function_args_expr = assert_cast<const ASTExpressionList *>(setting_function->arguments.get());
        if (!function_args_expr)
            throwBadConfiguration("expected a list of key=value arguments");

        auto function_args = function_args_expr->children;
        /// The parser always gives `equals` two children, but the AST may come from somewhere else,
        /// e.g. a query fuzzer, and the key and the value are indexed below.
        if (function_args.size() != 2)
            throwBadConfiguration("expected a key and a value in every key=value argument");

        auto * key_identifier = function_args[0]->as<ASTIdentifier>();
        if (!key_identifier)
            throwBadConfiguration("expected the key (key=value) to be identifier");

        std::string key = key_identifier->name();

        /// The disk is built from an `XMLConfiguration`, which resolves a repeated key to its first occurrence,
        /// so a later occurrence must not be able to change what the checks below see. A repeated key is
        /// rejected in a fresh definition. A definition stored before this check may still have one; it is
        /// loaded (on server startup and on short `ATTACH`), and only the first occurrence of each key counts
        /// for the checks, as it does for the disk.
        const bool is_repeated_key = !seen_keys.insert(key).second && !is_list_key(key);
        /// A `Replicated` database replays the definitions committed by other replicas, maybe by an older version.
        if (is_repeated_key && !is_loading_from_existing_metadata && !stored_definition && !isSecondaryDDLReplay(context))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The key `{}` is specified more than once in the disk configuration", key);

        Poco::AutoPtr<Poco::XML::Element> key_element(xml_document->createElement(Poco::XML::toXMLString(key)));
        root->appendChild(key_element);

        const auto value = getDiskFunctionArgumentValue(function_args[1]);
        Poco::XML::XMLString value_str(value.data(), value.size());

        /// `include`, `from_env` and `from_zk` were supported here up to 26.11. A definition that uses them is
        /// refused instead of being read literally, so that a placeholder such as `from_env SECRET` is never taken
        /// for the value itself. This applies to a definition stored by an older version as well.
        if (key == "include")
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "`include` is not supported in the configuration of a dynamic disk. Specify the values in the disk "
                "definition, or define the disk in the server configuration");
        for (const auto * substitution : {"from_env", "from_zk"})
            if (value_str.starts_with(substitution))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The value of the key `{}` starts with `{}`: such substitutions are not supported in the "
                    "configuration of a dynamic disk. Specify the value itself, or define the disk in the server "
                    "configuration",
                    key, substitution);

        if (is_repeated_key)
        {
            /// Not used by the disk, see above.
        }
        else if (key == "type" || key == "object_storage_type")
        {
            is_s3_disk |= (value_str == "s3" || value_str.starts_with("s3_"));
            is_gcs_disk |= (value_str == "gcs");
        }
        else if (key == "access_key_id")
            has_access_key_id = !value_str.empty();
        else if (key == "secret_access_key")
            has_secret_access_key = !value_str.empty();
        else if (key == "no_sign_request")
            has_no_sign_request = parseDiskConfigurationBool(value_str) == true;
        else if (key == "http_client")
            wants_gcp_oauth = boost::iequals(value_str, "gcp_oauth");
        else if (key == "google_adc_client_id")
            has_google_adc_client_id = !value_str.empty();
        else if (key == "google_adc_client_secret")
            has_google_adc_client_secret = !value_str.empty();
        else if (key == "google_adc_refresh_token")
            has_google_adc_refresh_token = !value_str.empty();
        else if (key == "google_service_account_key")
            has_google_service_account_key = !value_str.empty();
        else if (key == "use_environment_credentials")
            use_environment_credentials_off = parseDiskConfigurationBool(value_str) == false;
        else if (key == "role_arn")
            has_role_arn = !value_str.empty();
        else if (key == "service_account_key_file")
            has_service_account_key_file = !value_str.empty();
        else if (key == "service_account_key")
            has_gcs_service_account_key = !value_str.empty();
        else if (key == "access_token")
            has_gcs_access_token = !value_str.empty();
        else if (key == S3_SERVER_CREDENTIALS_MARKER)
            has_server_credentials_marker = parseDiskConfigurationBool(value_str) == true;

        Poco::AutoPtr<Poco::XML::Text> value_element(xml_document->createTextNode(value_str));
        key_element->appendChild(value_element);
    }

    /// A dynamic GCS disk created from user SQL must not read an arbitrary local file path supplied by the
    /// query: unlike the S3 credential checks below, this is not gated by a setting, mirroring how table
    /// functions such as `file` are confined to `user_files_path` rather than an opt-in. A `system`-database
    /// disk is server-internal (admin-configured, not user SQL), so it is exempt, as it is from the S3 restriction below.
    if (is_gcs_disk && has_service_account_key_file && !for_system_database)
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "A dynamic GCS disk created from user SQL may not use `service_account_key_file`, which would make "
            "the server read an arbitrary local file path supplied by the query. Provide the service account "
            "key inline with `service_account_key`, or configure `service_account_key_file` on a server-managed "
            "disk in the server configuration instead.");

    /// Match the table-function/engine restriction for a dynamic native GCS disk. Without an explicit
    /// native credential or `NOSIGN`, the client falls back to ADC and can borrow the server identity.
    /// `use_environment_credentials = 0` is the second anonymous form of the shared grammar: the native
    /// backend honours it as anonymous access (see `GCSObjectStorageSettings::loadFromConfig`), so it is
    /// a safe credential form here exactly like `no_sign_request`. A `role_arn` next to it is S3-only and
    /// the native path rejects it, so unlike the S3 branch below it needs no extra guard.
    const bool has_explicit_gcs_adc = has_google_adc_client_id && has_google_adc_client_secret && has_google_adc_refresh_token;
    const bool has_explicit_gcs_credentials = has_gcs_service_account_key || has_gcs_access_token || has_explicit_gcs_adc
        || has_no_sign_request || use_environment_credentials_off;

    const bool has_explicit_credentials = has_access_key_id && has_secret_access_key;
    const bool has_explicit_gcp_adc
        = (has_google_adc_client_id && has_google_adc_client_secret && has_google_adc_refresh_token) || has_google_service_account_key;
    /// `use_environment_credentials = 0` without a `role_arn` goes unsigned, so it is a safe anonymous form.
    const bool allowed_anonymous = use_environment_credentials_off && !has_role_arn;
    /// A safe credential form supplied by the definition.
    const bool ast_has_explicit_credentials = wants_gcp_oauth
        ? has_explicit_gcp_adc
        : (has_explicit_credentials || has_no_sign_request || allowed_anonymous);

    /// A user-created S3 disk must not resolve the server's own credentials: whether the disk relies on
    /// server-managed credentials (it would be refused under the restriction).
    const bool relies_on_server_credentials = is_s3_disk && !ast_has_explicit_credentials;
    /// Native GCS uses Application Default Credentials when the dynamic disk does not supply an explicit
    /// credential. This can resolve the server identity just like the S3 credential-provider chain does.
    const bool gcs_relies_on_server_credentials = is_gcs_disk && !has_explicit_gcs_credentials;

    /// A disk of a table in the `system` database is server-internal infrastructure (attached by the operator
    /// to ship system tables to S3 with the server's identity), exempt from the user-query restriction when the
    /// server setting allows it. Unlike the session setting this also applies on metadata reload, and `system`
    /// is not user-writable, so it does not relax the restriction for user queries.
    const bool system_disk_exempt = for_system_database
        && context->getGlobalContext()->getServerSettings()[ServerSetting::s3_allow_server_credentials_for_system_table_disks];

    /// A disk created with the credential opt-in records it in its stored definition (see the write side and
    /// createCustomDisk). The marker is honored only on metadata load -- on a fresh create it is ignored and
    /// the session setting decides -- so a user cannot self-grant by adding it to a `CREATE`.
    const bool marker_exempt = is_loading_from_existing_metadata && has_server_credentials_marker;
    const bool restriction_exempt = system_disk_exempt || marker_exempt;

    if (info)
    {
        info->ast_has_explicit_key_pair = has_explicit_credentials;
        info->ast_has_no_sign_request = has_no_sign_request;
        info->ast_has_use_environment_credentials_off = allowed_anonymous;
        info->ast_has_explicit_gcp_adc = has_explicit_gcp_adc;
        info->restriction_exempt = restriction_exempt;
        info->for_system_database = for_system_database;
        /// A fresh create that this check reads as relying on server credentials, while the session has the
        /// opt-in, is a *candidate* for the persisted marker -- so the disk is not re-restricted on reload. It is
        /// only a candidate because the answer here is deliberately conservative (see `is_s3_disk` above), which is
        /// right for refusing a create but would hand a durable grant to a disk whose backend is not S3 or GCS at
        /// all. The caller confirms the candidate against the configuration the disk is built from with
        /// `resolvedDiskConfigReliesOnServerCredentials` before writing the marker.
        info->may_persist_server_credentials_allowance = !is_loading_from_existing_metadata
            && (relies_on_server_credentials || gcs_relies_on_server_credentials)
            && !has_server_credentials_marker && !context->shouldRestrictUserQueryS3Credentials();
        info->uses_server_credentials = relies_on_server_credentials || gcs_relies_on_server_credentials;
    }

    if (gcs_relies_on_server_credentials && context->shouldRestrictUserQueryS3Credentials() && !restriction_exempt)
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "A dynamic native GCS disk created from user SQL may not use Application Default Credentials because "
            "they can resolve the server's identity. Provide `service_account_key`, `google_adc_*` refresh-token "
            "credentials, `no_sign_request` or `use_environment_credentials = 0`, or enable "
            "`s3_allow_server_credentials_in_user_queries` (`access_token` is not supported for a disk: its "
            "long-lived client cannot renew a bearer token)");

    if (relies_on_server_credentials && context->shouldRestrictUserQueryS3Credentials() && !restriction_exempt)
    {
        if (is_loading_from_existing_metadata
            && context->getGlobalContext()->getServerSettings()[ServerSetting::s3_load_table_anonymously_if_credentials_restricted])
        {
            LOG_WARNING(
                getLogger("getDiskConfigurationFromAST"),
                "Loading a dynamic S3 disk anonymously: it resolves server-managed credentials that are "
                "restricted for user queries (s3_allow_server_credentials_in_user_queries = 0). The disk will "
                "be inaccessible until its credentials resolve to a permitted source. Set the server setting "
                "s3_load_table_anonymously_if_credentials_restricted = 0 to fail loading instead.");

            /// The caller forces the disk anonymous (see `forceAnonymousS3DiskConfig`).
            if (info)
            {
                info->load_anonymously = true;
                info->uses_server_credentials = false;
            }
        }
        else
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "A dynamic S3 disk created from user SQL must provide a complete explicit "
                "`access_key_id`/`secret_access_key` pair, `no_sign_request`, or `use_environment_credentials = 0` "
                "(or, for `http_client = gcp_oauth`, a complete explicit Google ADC triple or `google_service_account_key`). "
                "It may not fall back to the server's own credentials."
#if !CLICKHOUSE_CLOUD
                " Enable the setting `s3_allow_server_credentials_in_user_queries` to allow it."
#endif
                );
    }

    return xml_document;
}

void forceAnonymousS3DiskConfig(Poco::Util::AbstractConfiguration & config)
{
    /// Force the S3 client unsigned: clear `http_client` (which would mint a GCP token regardless of the
    /// credentials provider) and set `no_sign_request = 1`. `setString` overwrites the value of the definition.
    config.setString("http_client", "");
    config.setString("no_sign_request", "1");

    /// The disk is intentionally inaccessible, so skip the startup access check: the table must load (and
    /// merely be inaccessible on query) rather than fail to attach.
    config.setString("skip_access_check", "1");

    /// An anonymous disk must not still send the request-auth material of its definition: generic/per-request
    /// headers (either can carry an `Authorization`) and the SSE-C key / SSE-KMS config. Remove them from the
    /// configuration here -- at the single point that forces a disk anonymous -- rather than in `getClient`,
    /// which cannot tell a forced-anonymous disk from an operator-configured `no_sign_request` disk that
    /// legitimately keeps its headers and encryption keys.
    /// A key can be repeated (`header`, `header[1]`, ...), and removing one occurrence renumbers the next ones,
    /// so remove the keys until none is left. The number of attempts is bounded by the number of elements.
    auto is_sensitive_key = [](const String & key)
    {
        return key.starts_with("header") || key.starts_with("access_header")
            || key.starts_with("server_side_encryption_customer_key_base64")
            || key.starts_with("server_side_encryption_kms_key_id")
            || key.starts_with("server_side_encryption_kms_encryption_context");
    };
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys("", keys);
    for (size_t attempts = keys.size() + 1;; --attempts)
    {
        auto it = std::ranges::find_if(keys, is_sensitive_key);
        if (it == keys.end())
            break;
        if (attempts == 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot remove the key `{}` from the configuration of a disk", *it);
        config.remove(*it);
        keys.clear();
        config.keys("", keys);
    }
}

namespace
{

/// The object storage type of a dynamic disk, with the precedence of `ObjectStorageFactory::create`: an
/// `object_storage_type` wins over the legacy `type`. So `disk(type = gcs, object_storage_type = local)` is a
/// local backend, not a GCS one. The definition of a dynamic disk is a flat list of `key = value` pairs, so its
/// configuration has no `locations.<name>` sections: the only backend it can describe is the one at the root.
String resolvedObjectStorageType(const Poco::Util::AbstractConfiguration & config)
{
    if (config.has("object_storage_type"))
        return config.getString("object_storage_type");
    return config.getString("type", "");
}

/// Whether the backend of a dynamic disk is an S3 one with credentials the definition did not prove explicit.
/// Returns false for a non-S3 backend or one whose auth is safe.
///
/// The configuration is compared with the credential forms of the definition (`info`), because it is not always the
/// definition as it was written: `forceAnonymousS3DiskConfig` gives NOSIGN to a disk whose definition relies on
/// server credentials, and such a disk still counts as one that does.
bool resolvedS3BackendIsRestricted(const Poco::Util::AbstractConfiguration & config, const DynamicS3DiskCredentialInfo & info)
{
    const String resolved_type = resolvedObjectStorageType(config);
    if (resolved_type != "s3" && !resolved_type.starts_with("s3_"))
        return false;

    const bool resolved_wants_gcp_oauth = boost::iequals(config.getString("http_client", ""), "gcp_oauth");
    const bool resolved_has_role_arn = !config.getString("role_arn", "").empty();
    const bool resolved_has_key_pair
        = !config.getString("access_key_id", "").empty() && !config.getString("secret_access_key", "").empty();
    const bool resolved_no_sign = config.getBool("no_sign_request", false);
    const bool resolved_use_env_off
        = config.has("use_environment_credentials") && !config.getBool("use_environment_credentials", true);

    bool safe = false;
    if (resolved_wants_gcp_oauth)
    {
        /// `gcp_oauth` mints a bearer token (server GCP metadata unless a complete ADC triple is given). It is
        /// checked before NOSIGN because NOSIGN only disables the AWS credentials provider: a disk that is both
        /// NOSIGN and `gcp_oauth` still mints and sends the server GCP token, so it is not anonymous.
        safe = info.ast_has_explicit_gcp_adc;
    }
    else if (resolved_no_sign)
    {
        /// NOSIGN sends no credentials at all. The definition itself must have asked for it.
        safe = info.ast_has_no_sign_request;
    }
    else if (resolved_has_role_arn || resolved_has_key_pair)
    {
        /// A `role_arn` assumes a role using an explicit base key pair; an explicit key pair is itself
        /// credentials.
        safe = info.ast_has_explicit_key_pair;
    }
    else if (resolved_use_env_off)
    {
        /// `use_environment_credentials = 0` with no key pair is anonymous.
        safe = info.ast_has_use_environment_credentials_off || info.ast_has_no_sign_request;
    }
    else
        safe = false; /// relies on the default `use_environment_credentials = 1` (server credentials)

    return !safe;
}

/// Whether the backend of a dynamic disk is a native GCS one that would fall back to Application Default
/// Credentials, which can resolve the server's identity. Returns false for a non-GCS backend or one whose auth
/// is safe.
///
/// `service_account_key_file` is deliberately not treated as a safe credential here: it is rejected outright for
/// a dynamic GCS disk created from user SQL, so it never reaches this question.
bool resolvedGCSBackendIsRestricted(const Poco::Util::AbstractConfiguration & config)
{
    if (resolvedObjectStorageType(config) != "gcs")
        return false;

    /// Both anonymous forms of the shared argument grammar send no credentials at all.
    const bool resolved_anonymous = config.getBool("no_sign_request", false)
        || (config.has("use_environment_credentials") && !config.getBool("use_environment_credentials", true));
    if (resolved_anonymous)
        return false;

    auto has = [&](const String & field) { return !config.getString(field, "").empty(); };
    const bool has_adc = has("google_adc_client_id") && has("google_adc_client_secret") && has("google_adc_refresh_token");
    return !has("service_account_key") && !has("access_token") && !has_adc;
}

}

bool resolvedDiskConfigReliesOnServerCredentials(
    const Poco::Util::AbstractConfiguration & config, const DynamicS3DiskCredentialInfo & info)
{
    return resolvedS3BackendIsRestricted(config, info) || resolvedGCSBackendIsRestricted(config);
}

#if USE_GOOGLE_CLOUD
/// Whether a disk created from user SQL, possibly behind wrappers, is a native GCS disk that relies on server-managed
/// credentials: Application Default Credentials, which can resolve the server's identity, or anything else for which
/// the creating session had to opt in, as recorded by the `_server_credentials_allowed` marker of its definition.
/// A disk from the server configuration may use them, so the walk stops there.
///
/// A disk with `read_only = 1` is a `ReadOnlyDiskWrapper` around the object storage disk built from the same
/// definition, and only the outer wrapper is marked as custom. So the inner disk of such a wrapper belongs to the
/// same custom disk and is inspected although it is not marked itself.
static bool customDiskUsesGCSServerCredentials(DiskPtr disk)
{
    bool inner_disk_of_custom_disk = false;
    for (; disk && (disk->isCustomDisk() || inner_disk_of_custom_disk); disk = disk->getDelegateDiskIfExists())
    {
        inner_disk_of_custom_disk = dynamic_cast<const ReadOnlyDiskWrapper *>(disk.get()) != nullptr;

        auto * object_storage_disk = dynamic_cast<DiskObjectStorage *>(disk.get());
        if (!object_storage_disk)
            continue;

        /// Every location, not only the local one: a write goes to every enabled location of a multi-location
        /// disk, so a GCS location next to a local S3 one is reached through the wrapper as well.
        for (const auto & [_, object_storage] : object_storage_disk->getObjectStorages())
        {
            if (object_storage->getType() != ObjectStorageType::GCS)
                continue;

            const auto settings = object_storage->getGCSObjectStorageSettings();
            if (settings->server_credentials_allowed
                || chooseGCSCredentialSource(*settings) == GCSCredentialSource::ApplicationDefault)
                return true;
        }
        return false;
    }
    return false;
}
#endif

void validateResolvedGCSDiskCredentials(
    const Poco::Util::AbstractConfiguration & config,
    ContextPtr context,
    bool is_loading_from_existing_metadata,
    const DynamicS3DiskCredentialInfo & info,
    bool stored_definition)
{
#if USE_GOOGLE_CLOUD
    /// A wrapper such as `encrypted` or `cache` may name a native GCS disk another session created with the
    /// credential opt-in. It is reused as it is, together with its authenticated client, so the wrapper is not a
    /// GCS backend by itself but still borrows the server-managed credentials.
    if (!is_loading_from_existing_metadata && !info.restriction_exempt && context->shouldRestrictUserQueryS3Credentials())
    {
        const String wrapped_disk = config.getString("disk", "");
        const auto disks = context->getDisksMap();
        if (auto it = disks.find(wrapped_disk); !wrapped_disk.empty() && it != disks.end() && customDiskUsesGCSServerCredentials(it->second))
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "A dynamic disk created from user SQL may not wrap the disk `{}`: it is a native GCS disk created from "
                "user SQL that relies on server-managed credentials, such as Application Default Credentials, which "
                "can resolve the server's identity."
#if !CLICKHOUSE_CLOUD
                " Enable `s3_allow_server_credentials_in_user_queries` to allow it."
#endif
                , wrapped_disk);
    }
#endif

    if (resolvedObjectStorageType(config) != "gcs")
        return;

    /// The experimental-feature gate is applied to the backend the object storage factory selects: the AST-level
    /// approximation is intentionally retained for the credential and arbitrary-file checks, but must not reject
    /// a non-GCS backend merely because a legacy `type = gcs` stands next to its `object_storage_type`.
    /// The gate applies to a definition the query supplies: a stored one (server startup, or a short `ATTACH`
    /// that re-reads the definition the server stored for the table) was opted in when the table was created.
    if (!is_loading_from_existing_metadata && !stored_definition && !context->getSettingsRef()[Setting::use_native_gcs])
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The native GCS object storage backend is experimental. Set `use_native_gcs = 1` to use "
            "`object_storage_type = gcs` in a dynamic disk");

    /// A `system`-database disk is server-internal, so it is exempt, as it is from the checks of the AST.
    if (info.for_system_database)
        return;

    /// `service_account_key_file` makes the server open a local file path. The check of the AST rejects it
    /// already; this is a second line of defence behind the AST classification.
    if (!config.getString("service_account_key_file", "").empty())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "A dynamic GCS disk created from user SQL may not use `service_account_key_file`, which would make "
            "the server read an arbitrary local file path. Configure `service_account_key_file` on a "
            "server-managed disk in the server configuration instead.");
}

#if USE_AZURE_BLOB_STORAGE
namespace
{

/// Whether a dynamic disk has an Azure backend. It is configured at the root, as the only backend of the disk.
bool isAzureDisk(const Poco::Util::AbstractConfiguration & config)
{
    const String type = config.has(".object_storage_type") ? config.getString(".object_storage_type") : config.getString(".type", "");
    return type.starts_with("azure");
}

AzureBlobStorage::ConnectionParams getAzureDiskConnectionParams(const Poco::Util::AbstractConfiguration & config, bool anonymous_fallback)
{
    return AzureBlobStorage::ConnectionParams
    {
        .endpoint = AzureBlobStorage::processEndpoint(config, ""),
        .auth_method = AzureBlobStorage::getAuthMethod(config, ""),
        .client_options = {},
        .blob_metadata = {},
        .forbid_implicit_credentials = true,
        .anonymous_fallback_for_server_credentials = anonymous_fallback,
        .follows_session_restriction = false,
        /// A disk takes the workload identity from the environment (`use_workload_identity`).
        .workload_identity_client_id = {},
        .workload_identity_tenant_id = {},
    };
}

}
#endif

bool azureDiskUsesServerIdentity([[maybe_unused]] const Poco::Util::AbstractConfiguration & config)
{
#if USE_AZURE_BLOB_STORAGE
    return isAzureDisk(config)
        && getAzureDiskConnectionParams(config, /*anonymous_fallback=*/ true).checkOrDropServerManagedCredentials();
#else
    return false;
#endif
}

bool hasAzureServerCredentialsMarker(const Poco::Util::AbstractConfiguration & config)
{
    return config.getBool("." + String(AZURE_SERVER_CREDENTIALS_MARKER), false);
}

void validateResolvedAzureDiskCredentials(
    [[maybe_unused]] Poco::Util::AbstractConfiguration & config,
    [[maybe_unused]] ContextPtr context,
    [[maybe_unused]] bool is_loading_from_existing_metadata,
    [[maybe_unused]] bool for_system_database)
{
#if USE_AZURE_BLOB_STORAGE
    /// A `system` table disk is server-internal infrastructure, exempt like an S3 one.
    const bool system_table_disk_allowed = for_system_database
        && context->getGlobalContext()->getServerSettings()[ServerSetting::s3_allow_server_credentials_for_system_table_disks];

    /// Only an Azure disk: the other disk types reject keys they do not know, e.g. a `cache` disk.
    if (!isAzureDisk(config))
        return;

    /// The marker is written only by the server, for a disk created with the opt-in, and honored only on reload.
    const bool server_credentials_allowed = (is_loading_from_existing_metadata && hasAzureServerCredentialsMarker(config))
        || system_table_disk_allowed;

    /// Written over the resolved configuration, so the object storage factory can trust it.
    config.setBool(AZURE_SERVER_CREDENTIALS_MARKER, server_credentials_allowed);

    if (server_credentials_allowed || !context->shouldRestrictUserQueryS3Credentials())
        return;

    const bool anonymous_fallback = is_loading_from_existing_metadata
        && context->getGlobalContext()->getServerSettings()[ServerSetting::s3_load_table_anonymously_if_credentials_restricted];
    getAzureDiskConnectionParams(config, anonymous_fallback).checkOrDropServerManagedCredentials();
#endif
}

bool diskUsesServerCredentials(const Poco::Util::AbstractConfiguration & config, const DynamicS3DiskCredentialInfo & info)
{
    return info.uses_server_credentials || azureDiskUsesServerIdentity(config)
        || resolvedDiskConfigReliesOnServerCredentials(config, info);
}

DiskConfigurationPtr getDiskConfigurationFromAST(const ASTs & disk_args, ContextPtr context)
{
    DynamicS3DiskCredentialInfo info;
    auto xml_document = getDiskConfigurationFromASTImpl(disk_args, context, /* is_loading_from_existing_metadata = */ false, &info);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> conf(new Poco::Util::XMLConfiguration());
    conf->load(xml_document);
    validateResolvedGCSDiskCredentials(*conf, context, /* is_loading_from_existing_metadata = */ false, info);
    if (info.load_anonymously)
        forceAnonymousS3DiskConfig(*conf);
    return conf;
}

ASTs convertDiskConfigurationToAST(const Poco::Util::AbstractConfiguration & configuration, const std::string & config_path)
{
    ASTs result;

    Poco::Util::AbstractConfiguration::Keys keys;
    configuration.keys(config_path, keys);

    for (const auto & key : keys)
    {
        result.push_back(
            makeASTOperator(
                "equals",
                make_intrusive<ASTIdentifier>(key),
                make_intrusive<ASTLiteral>(configuration.getString(config_path + "." + key))));
    }

    return result;
}

}
