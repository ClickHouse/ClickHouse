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
#include <Interpreters/evaluateConstantExpression.h>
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
#include <vector>
#include <boost/algorithm/string/trim.hpp>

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
    extern const SettingsBool dynamic_disk_allow_from_env;
    extern const SettingsBool dynamic_disk_allow_include;
    extern const SettingsBool dynamic_disk_allow_from_zk;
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

    const auto & settings = context->getSettingsRef();

    /// Track credential-related keys so a user-created S3 disk cannot resolve the server's own
    /// credentials. A restricted dynamic S3 disk must carry a complete explicit key pair or NOSIGN (and, for
    /// `gcp_oauth`, a complete explicit ADC triple); anything else would fall back to the server's
    /// environment / IMDS / instance-profile / AWS-config-file / GCP-metadata credentials.
    /// See Context::shouldRestrictUserQueryS3Credentials.
    /// The backend of a disk is picked the way `ObjectStorageFactory::create` picks it: `local` is a disk
    /// of its own, and for every other `type` the backend is `object_storage_type` when it is given and the
    /// `type` itself otherwise (the compatibility aliases). So a literal `object_storage_type` is what
    /// decides whether the disk is an S3 one, even when `type` is a compatibility alias like `s3`.
    bool has_type = false;
    bool type_is_s3 = false;
    bool type_is_local = false;
    /// Whether `type` or `object_storage_type` is supplied indirectly.
    bool type_is_indirect = false;
    /// Whether `type` itself is supplied indirectly.
    bool type_key_is_indirect = false;
    bool object_storage_type_is_s3 = false;
    bool object_storage_type_is_indirect = false;
    bool has_include = false;
    bool has_indirect_auth_field = false;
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
    /// A native GCS backend selected by a literal `type = gcs`, or `type = object_storage` with a literal
    /// `object_storage_type = gcs`.
    bool is_gcs_disk_via_type = false;
    bool is_gcs_disk_via_object_storage_type = false;
    bool has_service_account_key_file = false;
    bool has_indirect_gcs_credential_field = false;
    bool has_indirect_gcs_header = false;
    /// A literal, concrete non-GCS backend (any concrete `type` other than `gcs` and the `object_storage`
    /// wrapper, or `object_storage` with a literal non-GCS `object_storage_type`) -- used to decide whether an
    /// `include` could still resolve to a GCS backend.
    bool has_concrete_non_gcs_type = false;
    bool has_explicit_non_gcs_object_storage_type = false;
    /// `ObjectStorageFactory::create` selects the backend by `object_storage_type` whenever it is present and
    /// falls back to `type` only without it, for every disk type that uses the shared object storage creator.
    bool has_object_storage_type = false;
    /// Native GCS credential fields the AST supplied as literal values (vouched for by the SQL definition
    /// itself); their values are reported through `info` for the post-`include` re-check.
    bool has_gcs_service_account_key = false;
    bool has_gcs_access_token = false;
    std::unordered_map<String, String> ast_gcs_credentials;
    std::unordered_map<String, String> ast_gcs_headers;
    /// The number of occurrences of each `header*` key so far, to name them as `Poco::Util::XMLConfiguration` does.
    std::unordered_map<String, size_t> gcs_header_occurrences;

    /// `from_env`/`from_zk` substitute the value from a server-side source (an environment variable or a
    /// ZooKeeper node), so for credential/auth/type fields the literal placeholder must not be treated as a
    /// user-supplied value. A `${key}` property reference is indirect as well: `Poco::Util::AbstractConfiguration`
    /// expands it whenever the value is read, so `google_adc_client_secret = '${name}'` next to
    /// `name = 'from_env SECRET'` reads a server-side value through a literal-looking field.
    auto is_indirect_value = [](std::string_view v)
    {
        return v.starts_with("from_env") || v.starts_with("from_zk") || v.contains("${");
    };
    /// The keys that the disks read as lists (all their occurrences): the headers of S3 disks and the keys of encrypted disks.
    /// None of them is used by the checks below.
    auto is_list_key = [](const std::string & k)
    {
        return k == "key" || k == "key_hex" || k == "key_aws" || k == "key_gcp" || k == "key_azure"
            || startsWith(k, "header") || startsWith(k, "access_header");
    };
    auto is_s3_credential_or_auth_field = [](const std::string & k)
    {
        return k == "access_key_id" || k == "secret_access_key" || k == "session_token" || k == "role_arn"
            || k == "role_session_name" || k == "external_id" || k == "use_environment_credentials" || k == "http_client"
            || k == "service_account" || k == "metadata_service" || k == "request_token_path"
            || k == "google_adc_client_id" || k == "google_adc_client_secret" || k == "google_adc_refresh_token"
            || k == "google_service_account_key"
            || k == "server_side_encryption_customer_key_base64" || k == "server_side_encryption_kms_key_id"
            || k == "server_side_encryption_kms_encryption_context" || startsWith(k, "header") || startsWith(k, "access_header");
    };
    /// The credential fields the native GCS backend reads (see gcsSettings.cpp / getGCSClient).
    /// `service_account_key_file` is tracked separately above, since it is rejected even as a literal.
    /// `google_adc_token_uri` belongs to this set even though it carries no secret: it decides *where* the
    /// refresh token is POSTed, so a server-side value would redirect the SQL-supplied credential to an
    /// endpoint the query never named.
    auto is_gcs_credential_field = [](const std::string & k)
    {
        return k == "service_account_key" || k == "access_token" || k == "google_adc_client_id"
            || k == "google_adc_client_secret" || k == "google_adc_refresh_token" || k == "google_adc_token_uri";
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

        if (!function_args[1]->as<ASTLiteral>() && !function_args[1]->as<ASTIdentifier>())
            throwBadConfiguration("expected values to be literals or identifiers");

        auto value = evaluateConstantExpressionOrIdentifierAsLiteral(function_args[1], context);
        auto value_str = convertFieldToString<Poco::XML::XMLString>(value->as<ASTLiteral>()->value);

        const bool indirect = is_indirect_value(value_str);
        if (indirect && is_s3_credential_or_auth_field(key))
            has_indirect_auth_field = true;
        if (indirect && is_gcs_credential_field(key))
            has_indirect_gcs_credential_field = true;
        /// Keep the first occurrence, matching how `Poco::Util::XMLConfiguration` reads duplicate siblings.
        if (!indirect && is_gcs_credential_field(key) && !value_str.empty())
            ast_gcs_credentials.emplace(key, value_str);
        if (indirect && (startsWith(key, "header") || startsWith(key, "access_header")))
            has_indirect_gcs_header = true;
        if (startsWith(key, "header") || startsWith(key, "access_header"))
        {
            /// `Poco::Util::XMLConfiguration` names the repeated siblings `header`, `header[1]`, `header[2]`, ...
            /// Every occurrence takes a position, including an indirect one, so the names match the resolved ones.
            const size_t occurrence = gcs_header_occurrences[key]++;
            if (!indirect)
                ast_gcs_headers.emplace(occurrence == 0 ? key : fmt::format("{}[{}]", key, occurrence), value_str);
        }

        /// Every `include` is resolved, not only the first one.
        if (key == "include")
            has_include = true;
        else if (is_repeated_key)
        {
            /// Not used by the disk, see above.
        }
        else if (key == "type" || key == "object_storage_type")
        {
            /// A `${key}` property reference counts as indirect too (see `is_indirect_value`): with
            /// `type = '${name}', name = 'gcs'` the backend is whatever the referenced key holds, so it cannot be
            /// classified here and must go through the resolved checks.
            const bool type_indirect = indirect;
            const bool is_s3_value = (value_str == "s3" || value_str.starts_with("s3_"));
            /// `type_is_indirect` covers both keys (the GCS checks below), `type_key_is_indirect` only `type`.
            type_is_indirect |= type_indirect;
            if (key == "type")
            {
                has_type = true;
                type_is_s3 = is_s3_value;
                type_is_local = !type_indirect && value_str == "local";
                type_key_is_indirect = type_indirect;
                if (!type_indirect && value_str == "gcs")
                    is_gcs_disk_via_type = true;
                if (!type_indirect && value_str != "gcs" && value_str != "object_storage")
                    has_concrete_non_gcs_type = true;
            }
            else /// object_storage_type
            {
                has_object_storage_type = true;
                object_storage_type_is_s3 = is_s3_value;
                object_storage_type_is_indirect = type_indirect;
                if (!type_indirect && value_str == "gcs")
                    is_gcs_disk_via_object_storage_type = true;
                if (!type_indirect && value_str != "gcs")
                    has_explicit_non_gcs_object_storage_type = true;
            }
        }
        else if (key == "access_key_id")
            has_access_key_id = !value_str.empty() && !indirect;
        else if (key == "secret_access_key")
            has_secret_access_key = !value_str.empty() && !indirect;
        else if (key == "no_sign_request")
            has_no_sign_request = !indirect && parseDiskConfigurationBool(value_str) == true;
        else if (key == "http_client")
            wants_gcp_oauth = !indirect && boost::iequals(value_str, "gcp_oauth");
        else if (key == "google_adc_client_id")
            has_google_adc_client_id = !value_str.empty() && !indirect;
        else if (key == "google_adc_client_secret")
            has_google_adc_client_secret = !value_str.empty() && !indirect;
        else if (key == "google_adc_refresh_token")
            has_google_adc_refresh_token = !value_str.empty() && !indirect;
        else if (key == "google_service_account_key")
            has_google_service_account_key = !value_str.empty() && !indirect;
        else if (key == "use_environment_credentials")
            use_environment_credentials_off = !indirect && parseDiskConfigurationBool(value_str) == false;
        else if (key == "role_arn")
            has_role_arn = !value_str.empty() && !indirect;
        else if (key == "service_account_key_file")
            /// Tracked regardless of `indirect`: a value supplied via `from_env`/`from_zk` still resolves to a
            /// server-side file path that the native GCS backend opens, so it must be rejected below exactly like
            /// a literal path (the placeholder string is itself non-empty).
            has_service_account_key_file = !value_str.empty();
        else if (key == "service_account_key")
            has_gcs_service_account_key = !value_str.empty() && !indirect;
        else if (key == "access_token")
            has_gcs_access_token = !value_str.empty() && !indirect;
        else if (key == S3_SERVER_CREDENTIALS_MARKER)
            has_server_credentials_marker = !indirect && parseDiskConfigurationBool(value_str) == true;

        if (key == "include")
        {
            if (!is_loading_from_existing_metadata && !settings[Setting::dynamic_disk_allow_include])
                throw Exception(
                    ErrorCodes::ACCESS_DENIED,
                    "Using `include` in dynamic disk configuration is disabled by the setting `dynamic_disk_allow_include`");
            key_element->setAttribute("incl", value_str);
        }
        else if (value_str.starts_with("from_env"))
        {
            if (!is_loading_from_existing_metadata && !settings[Setting::dynamic_disk_allow_from_env])
                throw Exception(
                    ErrorCodes::ACCESS_DENIED,
                    "Using `from_env` in dynamic disk configuration is disabled by the setting `dynamic_disk_allow_from_env`");
            value_str = value_str.substr(std::strlen("from_env"));
            boost::trim(value_str);
            key_element->setAttribute("from_env", value_str);
        }
        else if (value_str.starts_with("from_zk"))
        {
            if (!is_loading_from_existing_metadata && !settings[Setting::dynamic_disk_allow_from_zk])
                throw Exception(
                    ErrorCodes::ACCESS_DENIED,
                    "Using `from_zk` in dynamic disk configuration is disabled by the setting `dynamic_disk_allow_from_zk`");
            value_str = value_str.substr(std::strlen("from_zk"));
            boost::trim(value_str);
            key_element->setAttribute("from_zk", value_str);
        }
        else
        {
            Poco::AutoPtr<Poco::XML::Text> value_element(xml_document->createTextNode(value_str));
            key_element->appendChild(value_element);
        }
    }

    /// A dynamic GCS disk created from user SQL must not read an arbitrary local file path supplied by the
    /// query: unlike the S3 credential checks below, this is not gated by a setting, mirroring how table
    /// functions such as `file` are confined to `user_files_path` rather than an opt-in. A `system`-database
    /// disk is server-internal (admin-configured, not user SQL), so it is exempt like the S3 restriction above.
    /// A backend that cannot be proven non-GCS at parse time -- the `type`, or for the `object_storage` wrapper
    /// its `object_storage_type`, is supplied indirectly (`from_env`/`from_zk`) and could resolve to `gcs`, or
    /// an `include` is present without a literal non-GCS type (the include could supply `type = gcs`) -- is
    /// treated conservatively as potentially GCS, the same way `maybe_s3_disk` below treats indirect types and
    /// `include`. The `service_account_key_file` value is likewise rejected whether it is a literal path or an
    /// indirect one, since an indirect value still resolves to a server-side path the backend opens.
    /// The backend is classified with the precedence of `ObjectStorageFactory::create`: a literal
    /// `object_storage_type = gcs` selects native GCS under any `type` (`local_blob_storage`, `s3`, ...), and
    /// `type` decides only when `object_storage_type` is absent. A literal `type = gcs` is still counted as GCS
    /// next to a non-GCS `object_storage_type`, which only makes the checks below stricter.
    const bool is_gcs_disk = is_gcs_disk_via_type || is_gcs_disk_via_object_storage_type;
    const bool type_explicitly_non_gcs = has_object_storage_type
        ? has_explicit_non_gcs_object_storage_type && !is_gcs_disk_via_type
        : has_concrete_non_gcs_type;
    const bool maybe_gcs_disk = is_gcs_disk || type_is_indirect || (has_include && !type_explicitly_non_gcs);
    if (maybe_gcs_disk && has_service_account_key_file && !for_system_database)
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "A dynamic GCS disk created from user SQL may not use `service_account_key_file`, which would make "
            "the server read an arbitrary local file path supplied by the query (this also applies when the path, "
            "or the backend type, is supplied indirectly via `from_env`/`from_zk`). Provide the service account "
            "key inline with `service_account_key`, or configure `service_account_key_file` on a server-managed "
            "disk in the server configuration instead.");

    /// The other native GCS credential fields (`service_account_key`, `access_token`, `google_adc_*`) are
    /// accepted as literals -- the user supplies their own credential material -- but not indirectly: a
    /// `from_env`/`from_zk` placeholder resolves on the server, so it would authenticate the query as whatever
    /// identity the server keeps in its environment or ZooKeeper. Fail closed like the `service_account_key_file`
    /// check above (unconditional, not opt-in-gated), with the same `system`-database exemption.
    if (maybe_gcs_disk && has_indirect_gcs_credential_field && !for_system_database)
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "A dynamic GCS disk created from user SQL may not supply a credential field (`service_account_key`, "
            "`access_token`, or `google_adc_*`, including the `google_adc_token_uri` the refresh token is sent "
            "to) indirectly via `from_env`/`from_zk` or a property reference to another key: the value resolves "
            "on the server, so the disk would authenticate with server-managed auth material, or present its "
            "credential to a server-chosen endpoint (this also applies when the backend type is supplied "
            "indirectly). Provide the value as a literal, or configure the disk in the server configuration instead.");

    /// Match the table-function/engine restriction for a dynamic native GCS disk. Without an explicit
    /// native credential or `NOSIGN`, the client falls back to ADC and can borrow the server identity.
    /// `use_environment_credentials = 0` is the second anonymous form of the shared grammar: the native
    /// backend honours it as anonymous access (see `GCSObjectStorageSettings::loadFromConfig`), so it is
    /// a safe credential form here exactly like `no_sign_request`. A `role_arn` next to it is S3-only and
    /// the native path rejects it, so unlike the S3 branch below it needs no extra guard.
    const bool has_explicit_gcs_adc = has_google_adc_client_id && has_google_adc_client_secret && has_google_adc_refresh_token;
    const bool has_explicit_gcs_credentials = has_gcs_service_account_key || has_gcs_access_token || has_explicit_gcs_adc
        || has_no_sign_request || use_environment_credentials_off;
    /// A user-created S3 disk must not resolve the server's own credentials. Indirection (`from_env`/`from_zk`
    /// on the type or auth fields, or an `include`) is treated as potentially-S3 unless the backend is known
    /// to be a literal non-S3 one. `type = local` is a disk of its own; otherwise a literal `object_storage_type`
    /// is authoritative -- both for the `object_storage` wrapper and for a compatibility alias such as
    /// `type = s3`, which `DiskFromAST` and `ObjectStorageFactory::create` also let it override. An indirect
    /// `type` next to a literal non-S3 `object_storage_type` is still non-S3: whichever of the two the backend
    /// ends up being taken from (`local` if the substitution resolves to it), it is not S3.
    const bool backend_from_object_storage_type = has_object_storage_type && !type_is_local;
    const bool backend_is_s3 = backend_from_object_storage_type ? object_storage_type_is_s3 : type_is_s3;
    const bool backend_is_indirect
        = backend_from_object_storage_type ? object_storage_type_is_indirect : type_key_is_indirect;
    const bool backend_is_known = backend_from_object_storage_type || (has_type && !type_key_is_indirect);

    const bool type_explicitly_non_s3 = backend_is_known && !backend_is_s3 && !backend_is_indirect;
    const bool maybe_s3_disk = backend_is_s3 || backend_is_indirect || (has_include && !type_explicitly_non_s3);

    const bool has_explicit_credentials = has_access_key_id && has_secret_access_key;
    const bool has_explicit_gcp_adc
        = (has_google_adc_client_id && has_google_adc_client_secret && has_google_adc_refresh_token) || has_google_service_account_key;
    /// `use_environment_credentials = 0` without a `role_arn` goes unsigned, so it is a safe anonymous form.
    const bool allowed_anonymous = use_environment_credentials_off && !has_role_arn;
    /// A safe credential form supplied by the AST itself (literal values); a substitution/`include` value does not count.
    const bool ast_has_explicit_credentials = wants_gcp_oauth
        ? has_explicit_gcp_adc
        : (has_explicit_credentials || has_no_sign_request || allowed_anonymous);

    /// Whether the disk relies on server-managed credentials (it would be refused under the restriction).
    /// When an indirect backend type has explicit native GCS credentials, defer this check until substitutions
    /// are resolved: treating it as S3 here rejects a safe native GCS disk and incorrectly persists the S3
    /// credential opt-in. A resolved S3 backend is checked by `validateResolvedS3DiskCredentials` below.
    const bool relies_on_server_credentials
        = maybe_s3_disk && (has_include || has_indirect_auth_field
            || (!ast_has_explicit_credentials && !(type_is_indirect && has_explicit_gcs_credentials)));
    /// Native GCS uses Application Default Credentials when the dynamic disk does not supply an explicit
    /// credential. This can resolve the server identity just like the S3 credential-provider chain does.
    const bool gcs_relies_on_server_credentials
        = maybe_gcs_disk && (has_indirect_gcs_header || !has_explicit_gcs_credentials);
    /// With an `include` or an indirect backend type, `maybe_gcs_disk` is only a guess: the backend may resolve to
    /// S3, HDFS or a local disk. Such a disk is re-checked against its resolved configuration by
    /// `validateResolvedGCSDiskCredentials` (and `diskUsesServerCredentials` asks the resolved configuration too), so
    /// the guess decides only a disk whose literal definition is the whole story. Acting on it would refuse an S3 disk
    /// with its own literal key pair, and make a non-GCS disk created with the credential opt-in unloadable on restart:
    /// the opt-in marker is persisted only when the resolved configuration needs it.
    const bool gcs_literal_disk_relies_on_server_credentials
        = gcs_relies_on_server_credentials && !has_include && !type_is_indirect;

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
        info->has_include = has_include;
        info->has_indirect_backend_type = type_is_indirect;
        info->ast_has_explicit_key_pair = has_explicit_credentials;
        info->ast_has_no_sign_request = has_no_sign_request;
        info->ast_has_use_environment_credentials_off = allowed_anonymous;
        info->ast_has_explicit_gcp_adc = has_explicit_gcp_adc;
        info->restriction_exempt = restriction_exempt;
        info->for_system_database = for_system_database;
        info->ast_gcs_credentials = std::move(ast_gcs_credentials);
        info->ast_gcs_headers = std::move(ast_gcs_headers);
        info->ast_has_indirect_gcs_header = has_indirect_gcs_header;
        /// A fresh create that the pre-resolution check reads as relying on server credentials, while the
        /// session has the opt-in, is a *candidate* for the persisted marker -- so the disk is not
        /// re-restricted on reload. It is only a candidate because the answer here is deliberately
        /// conservative: `maybe_s3_disk` / `maybe_gcs_disk` treat an `include` or an indirect type as
        /// potentially S3/GCS, which is right for refusing a create but would hand a durable grant to a disk
        /// whose backend is not S3 or GCS at all. The caller confirms the candidate against the resolved
        /// configuration with `resolvedDiskConfigReliesOnServerCredentials` before writing the marker.
        /// An `include` or an indirect backend type is always a candidate, even when the literal root is
        /// anonymous: the substituted configuration can add a `locations.<name>` child (or replace the root
        /// backend) that relies on server credentials, and the post-resolution checks re-apply the restriction
        /// to it on reload. Only the resolved configuration can tell whether the disk needs the marker.
        info->may_persist_server_credentials_allowance = !is_loading_from_existing_metadata
            && (relies_on_server_credentials || gcs_relies_on_server_credentials || has_include || type_is_indirect)
            && !has_server_credentials_marker && !context->shouldRestrictUserQueryS3Credentials();
        info->uses_server_credentials = relies_on_server_credentials || gcs_literal_disk_relies_on_server_credentials;
    }

    if (gcs_literal_disk_relies_on_server_credentials && context->shouldRestrictUserQueryS3Credentials() && !restriction_exempt)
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

            /// Force the disk anonymous once `include` is resolved (see forceAnonymousS3DiskConfig); we
            /// cannot rewrite the DOM here because DiskFromAST processes `include` after this returns.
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
                "(or, for `http_client = gcp_oauth`, a complete explicit Google ADC triple or `google_service_account_key`), with literal values "
                "and no `include`. It may not fall back to the server's own credentials."
#if !CLICKHOUSE_CLOUD
                " Enable the setting `s3_allow_server_credentials_in_user_queries` to allow it."
#endif
                );
    }

    return xml_document;
}

void forceAnonymousS3DiskConfigAtPrefix(Poco::Util::AbstractConfiguration & config, const String & prefix)
{
    /// Force the S3 client unsigned: clear `http_client` (which would mint a GCP token regardless of the
    /// credentials provider) and set `no_sign_request = 1`. `setString` overwrites any inherited value. The
    /// `prefix` selects the backend: empty for the disk root, or `locations.<name>.` for a multi-location child.
    config.setString(prefix + "http_client", "");
    config.setString(prefix + "no_sign_request", "1");

    /// The disk is intentionally inaccessible, so skip the startup access check: the table must load (and
    /// merely be inaccessible on query) rather than fail to attach. `skip_access_check` is read from the disk
    /// root and applied to every location child, so set it once at the root regardless of `prefix`.
    config.setString("skip_access_check", "1");

    /// An anonymous disk must not still send request-auth material inherited from the server `<s3>`/endpoint
    /// config: generic/per-request headers (either can carry an `Authorization`) and the SSE-C key / SSE-KMS
    /// config. Remove them from the resolved config here -- at the single point that forces a disk anonymous --
    /// rather than in `getClient`, which cannot tell a forced-anonymous disk from an operator-configured
    /// `no_sign_request` disk that legitimately keeps its headers and encryption keys.
    /// A key can be repeated (`header`, `header[1]`, ...), and removing one occurrence renumbers the next ones,
    /// so remove the keys until none is left. The number of attempts is bounded by the number of elements.
    const String enum_root = prefix.empty() ? "" : prefix.substr(0, prefix.size() - 1);
    auto is_sensitive_key = [](const String & key)
    {
        return key.starts_with("header") || key.starts_with("access_header")
            || key.starts_with("server_side_encryption_customer_key_base64")
            || key.starts_with("server_side_encryption_kms_key_id")
            || key.starts_with("server_side_encryption_kms_encryption_context");
    };
    Poco::Util::AbstractConfiguration::Keys backend_keys;
    config.keys(enum_root, backend_keys);
    for (size_t attempts = backend_keys.size() + 1;; --attempts)
    {
        auto it = std::ranges::find_if(backend_keys, is_sensitive_key);
        if (it == backend_keys.end())
            break;
        if (attempts == 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot remove the key `{}` from the configuration of a disk", *it);
        config.remove(prefix + *it);
        backend_keys.clear();
        config.keys(enum_root, backend_keys);
    }
}

namespace
{

/// Every object-storage backend a resolved disk configuration describes, exactly as `registerDiskObjectStorage`
/// builds them: one `locations.<name>.` prefix per child of a multi-location `DiskObjectStorage`, or else the disk
/// root. Each child is built independently, with its own type and credentials, so an `include` can hide a backend
/// behind a root that proves something else -- every check that reasons about "the backend" has to visit all of
/// them. When `locations` is present, the root is not built as an object storage at all, so it is not a backend:
/// treating it as one would let a remote `type` on the root earn a `_server_credentials_allowed` marker that no
/// backend of the disk actually needed.
std::vector<String> collectResolvedBackendPrefixes(const Poco::Util::AbstractConfiguration & config)
{
    if (!config.has("locations"))
        return {""};

    std::vector<String> prefixes;
    Poco::Util::AbstractConfiguration::Keys locations;
    config.keys("locations", locations);
    for (const auto & location : locations)
        prefixes.push_back("locations." + location + ".");
    return prefixes;
}

/// The object storage type of one resolved backend, with the precedence of `ObjectStorageFactory::create`: an
/// `object_storage_type` wins over the legacy `type`. So `disk(type = gcs, include = 'foo')` where `foo` supplies
/// `object_storage_type = local` is a local backend, not a GCS one.
String resolvedObjectStorageType(const Poco::Util::AbstractConfiguration & config, const String & prefix)
{
    if (config.has(prefix + "object_storage_type"))
        return config.getString(prefix + "object_storage_type");
    return config.getString(prefix + "type", "");
}

/// Whether one resolved object-storage backend (the disk root, or a single `locations.<name>` child selected by
/// `prefix`) is an S3 backend that resolved to credentials the AST did not prove explicit, and so must be
/// downgraded to anonymous or rejected. Returns false for a non-S3 backend or one whose resolved auth is safe.
bool resolvedS3BackendIsRestricted(
    const Poco::Util::AbstractConfiguration & config, const String & prefix, bool is_root, const DynamicS3DiskCredentialInfo & info)
{
    auto key = [&](const String & k) { return prefix + k; };
    /// Pick the backend the same way `ObjectStorageFactory::create` does: a root `type = local` is a disk of
    /// its own, and otherwise `object_storage_type` is authoritative when it is given, so a compatibility
    /// alias `type = s3` next to `object_storage_type = local` is a local backend.
    const String type = config.getString(key("type"), "");
    const String backend = (is_root && type == "local") ? type : config.getString(key("object_storage_type"), type);
    const bool resolved_backend_is_s3 = backend == "s3" || backend.starts_with("s3_");
    if (!resolved_backend_is_s3)
        return false;

    const bool resolved_wants_gcp_oauth = boost::iequals(config.getString(key("http_client"), ""), "gcp_oauth");
    const bool resolved_has_role_arn = !config.getString(key("role_arn"), "").empty();
    const bool resolved_has_key_pair
        = !config.getString(key("access_key_id"), "").empty() && !config.getString(key("secret_access_key"), "").empty();
    const bool resolved_no_sign = config.getBool(key("no_sign_request"), false);
    const bool resolved_use_env_off
        = config.has(key("use_environment_credentials")) && !config.getBool(key("use_environment_credentials"), true);

    bool safe = false;
    if (resolved_wants_gcp_oauth)
    {
        /// `gcp_oauth` mints a bearer token (server GCP metadata unless a complete ADC triple is given). It is
        /// checked before NOSIGN because NOSIGN only disables the AWS credentials provider: a child that is both
        /// NOSIGN and `gcp_oauth` still mints and sends the server GCP token, so it is not anonymous.
        safe = is_root && info.ast_has_explicit_gcp_adc;
    }
    else if (resolved_no_sign)
    {
        /// NOSIGN sends no credentials at all, so it is anonymous regardless of where it was configured. For the
        /// root this still requires the AST itself to have proved NOSIGN (an `include` could otherwise inject it).
        safe = is_root ? info.ast_has_no_sign_request : true;
    }
    else if (resolved_has_role_arn || resolved_has_key_pair)
    {
        /// A `role_arn` assumes a role using an explicit base key pair; an explicit key pair is itself
        /// credentials. These are trusted only when they came from the literal SQL of *this* backend. The AST
        /// flags describe the disk root only, so a `locations.<name>` child whose key pair / role was resolved
        /// from the `include` (or server config) is not vouched for by a key pair on the root wrapper.
        safe = is_root && info.ast_has_explicit_key_pair;
    }
    else if (resolved_use_env_off)
    {
        /// `use_environment_credentials = 0` with no key pair is anonymous. For the root the AST must have
        /// proved it; a child resolving to it (no keys, no role, no gcp) is genuinely anonymous either way.
        safe = is_root ? (info.ast_has_use_environment_credentials_off || info.ast_has_no_sign_request) : true;
    }
    else
        safe = false; /// resolved relies on the default `use_environment_credentials = 1` (server credentials)

    return !safe;
}

/// Whether the resolved value of a native GCS credential field is exactly the literal the SQL definition put on
/// the disk root. `doIncludesRecursive` inserts the included children before the `<include>` node and duplicate
/// siblings resolve to the first one, so `include = 'creds', service_account_key = 'dummy'` reads the *included*
/// key while the AST vouched only for `'dummy'`; comparing the values, rather than asking whether the AST
/// carried a field of that name, is what tells the two apart. A `locations.<name>` child is never vouched for:
/// it is constructed independently, so a credential on the root says nothing about it.
bool resolvedGCSCredentialIsVouchedFor(
    const Poco::Util::AbstractConfiguration & config,
    const String & prefix,
    bool is_root,
    const DynamicS3DiskCredentialInfo & info,
    const String & field)
{
    const String resolved = config.getString(prefix + field, "");
    if (resolved.empty() || !is_root)
        return false;
    const auto it = info.ast_gcs_credentials.find(field);
    return it != info.ast_gcs_credentials.end() && it->second == resolved;
}

/// Whether one resolved object-storage backend (the disk root, or a single `locations.<name>` child selected by
/// `prefix`) is a native GCS backend that would fall back to Application Default Credentials, which can resolve
/// the server's identity. Returns false for a non-GCS backend or one whose resolved auth is safe.
///
/// `service_account_key_file` is deliberately not treated as a safe credential here: it is rejected outright for
/// a dynamic GCS disk created from user SQL (both pre- and post-resolution), so it never reaches this question.
bool resolvedGCSBackendIsRestricted(
    const Poco::Util::AbstractConfiguration & config, const String & prefix, bool is_root, const DynamicS3DiskCredentialInfo & info)
{
    auto key = [&](const String & k) { return prefix + k; };
    if (resolvedObjectStorageType(config, prefix) != "gcs")
        return false;

    /// A `from_env`/`from_zk` header on the root resolves on the server and can carry its auth material even next
    /// to an anonymous form, exactly as the pre-resolution check (`has_indirect_gcs_header`) treats it.
    if (is_root && info.ast_has_indirect_gcs_header)
        return true;

    /// Both anonymous forms of the shared argument grammar send no credentials at all, so they are safe wherever
    /// they were configured -- an `include` cannot use them to borrow the server identity.
    const bool resolved_anonymous = config.getBool(key("no_sign_request"), false)
        || (config.has(key("use_environment_credentials")) && !config.getBool(key("use_environment_credentials"), true));
    if (resolved_anonymous)
        return false;

    auto vouched = [&](const String & field) { return resolvedGCSCredentialIsVouchedFor(config, prefix, is_root, info, field); };
    /// The token endpoint is optional -- absent, the SDK's own Google endpoint is used -- but when the resolved
    /// configuration does carry one, the SQL definition must have vouched for it too: an endpoint the query never
    /// named would receive the refresh token the query did supply.
    const bool token_uri_is_own
        = config.getString(key("google_adc_token_uri"), "").empty() || vouched("google_adc_token_uri");
    const bool vouched_adc = vouched("google_adc_client_id") && vouched("google_adc_client_secret")
        && vouched("google_adc_refresh_token") && token_uri_is_own;
    return !vouched("service_account_key") && !vouched("access_token") && !vouched_adc;
}

}

bool resolvedDiskConfigReliesOnServerCredentials(
    const Poco::Util::AbstractConfiguration & config, const DynamicS3DiskCredentialInfo & info)
{
    for (const auto & prefix : collectResolvedBackendPrefixes(config))
    {
        const bool is_root = prefix.empty();
        if (resolvedS3BackendIsRestricted(config, prefix, is_root, info)
            || resolvedGCSBackendIsRestricted(config, prefix, is_root, info))
            return true;
    }
    return false;
}

void forceAnonymousS3DiskConfig(Poco::Util::AbstractConfiguration & config, const DynamicS3DiskCredentialInfo & info)
{
    /// The pre-resolution check found that the disk root relies on server-managed credentials, so the root is
    /// forced anonymous. An `include` can also resolve `locations.<name>` children, and a multi-location
    /// `DiskObjectStorage` builds one object storage per child, each with its own `object_storage_type` and
    /// auth. So every child is checked on its own the way the post-resolution check does it, and only an S3
    /// child whose resolved auth is not proved safe is forced anonymous: a non-S3 or an already anonymous
    /// child keeps its configuration instead of being degraded together with the root.
    forceAnonymousS3DiskConfigAtPrefix(config, "");
    if (config.has("locations"))
    {
        Poco::Util::AbstractConfiguration::Keys locations;
        config.keys("locations", locations);
        for (const auto & location : locations)
        {
            const String prefix = "locations." + location + ".";
            if (resolvedS3BackendIsRestricted(config, prefix, /* is_root */ false, info))
                forceAnonymousS3DiskConfigAtPrefix(config, prefix);
        }
    }
}

void validateResolvedS3DiskCredentials(
    Poco::Util::AbstractConfiguration & config, ContextPtr context, bool is_loading_from_existing_metadata, const DynamicS3DiskCredentialInfo & info)
{
    /// Re-check after `include` is resolved: an `include` can inject an S3 type and credentials past the
    /// pre-resolution check (the disk is then built with `for_disk_s3 = true`, bypassing `getClient`). An
    /// `include`d disk or one with an indirect backend type needs this; the resolved auth mode is validated
    /// against the form the AST itself proved.
    /// `restriction_exempt` carries a pre-resolution exemption (e.g. a server-internal `system`-database disk).
    if ((!info.has_include && !info.has_indirect_backend_type) || !context->shouldRestrictUserQueryS3Credentials() || info.restriction_exempt)
        return;

    /// Check the disk root and every `locations.<name>` child: a multi-location `DiskObjectStorage` builds one
    /// object storage per child, each with its own `object_storage_type`, so an `include` can hide an S3 child
    /// (built with `for_disk_s3 = true`) behind a root that proves non-S3.
    std::vector<String> restricted_prefixes;
    for (const auto & prefix : collectResolvedBackendPrefixes(config))
        if (resolvedS3BackendIsRestricted(config, prefix, /* is_root */ prefix.empty(), info))
            restricted_prefixes.push_back(prefix);

    if (restricted_prefixes.empty())
        return;

    if (is_loading_from_existing_metadata
        && context->getGlobalContext()->getServerSettings()[ServerSetting::s3_load_table_anonymously_if_credentials_restricted])
    {
        LOG_WARNING(
            getLogger("getDiskConfigurationFromAST"),
            "Loading a dynamic S3 disk anonymously: an `include` resolves to an S3 backend whose credentials are "
            "not provided explicitly in the SQL definition, so they may be server-managed, which is restricted for "
            "user queries (s3_allow_server_credentials_in_user_queries = 0). The disk will be inaccessible. Set the "
            "server setting s3_load_table_anonymously_if_credentials_restricted = 0 to fail loading instead.");
        for (const auto & prefix : restricted_prefixes)
            forceAnonymousS3DiskConfigAtPrefix(config, prefix);
    }
    else
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "A dynamic S3 disk created from user SQL that uses `include` must provide its credentials explicitly "
            "in the SQL definition (a complete `access_key_id`/`secret_access_key` pair, `no_sign_request`, or "
            "`use_environment_credentials = 0`; or, for `http_client = gcp_oauth`, a complete explicit Google ADC "
            "triple or `google_service_account_key`). It may not take the S3 type or credentials from the included configuration, which could "
            "resolve the server's own credentials."
#if !CLICKHOUSE_CLOUD
            " Enable `s3_allow_server_credentials_in_user_queries` to allow it."
#endif
            );
}

#if USE_GOOGLE_CLOUD
/// Whether a disk created from user SQL, possibly behind wrappers, is a native GCS disk that relies on server-managed
/// credentials: Application Default Credentials, which can resolve the server's identity, or anything else for which
/// the creating session had to opt in, such as a `from_env` header, as recorded by the `_server_credentials_allowed`
/// marker of its definition. A disk from the server configuration may use them, so the walk stops there.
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
                "can resolve the server's identity, or a header resolved on the server."
#if !CLICKHOUSE_CLOUD
                " Enable `s3_allow_server_credentials_in_user_queries` to allow it."
#endif
                , wrapped_disk);
    }
#endif

    /// Re-check after `include` is resolved, mirroring `validateResolvedS3DiskCredentials`: an `include` can
    /// inject a `gcs` backend with `service_account_key_file` or credential fields past the pre-resolution AST
    /// checks (which only see the keys present in the AST itself). A `system`-database disk is server-internal,
    /// exempt like the pre-resolution GCS checks. An included credential-less GCS backend would use Application
    /// Default Credentials, so it also needs the same opt-in-gated restriction as the initial AST check.
    /// Included headers are different: the session-only opt-in has no durable representation in table metadata,
    /// so accepting one would let a table become unloadable after restart under the default restriction.
    /// Check the disk root and every `locations.<name>` child: a multi-location `DiskObjectStorage` builds one
    /// object storage per child, so an `include` can hide a GCS child behind a non-GCS root.
    for (const auto & prefix : collectResolvedBackendPrefixes(config))
    {
        auto key = [&](const String & k) { return prefix + k; };
        if (resolvedObjectStorageType(config, prefix) != "gcs")
            continue;

        /// Resolve the experimental-feature gate after `include`, `from_env`, and `from_zk` are processed.
        /// The AST-level approximation is intentionally retained for credential and arbitrary-file checks, but
        /// must not reject a non-GCS backend merely because its type was supplied indirectly.
        /// The gate applies to a definition the query supplies: a stored one (server startup, or a short `ATTACH`
        /// that re-reads the definition the server stored for the table) was opted in when the table was created.
        if (!is_loading_from_existing_metadata && !stored_definition && !context->getSettingsRef()[Setting::use_native_gcs])
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The native GCS object storage backend is experimental. Set `use_native_gcs = 1` to use "
                "`object_storage_type = gcs` in a dynamic disk");

        if (info.for_system_database)
            continue;

        /// `service_account_key_file` makes the server open a local file path; the pre-resolution check rejects
        /// it even as a literal, so a resolved value is rejected regardless of its provenance. This runs for a
        /// definition without an `include` too, as a second line of defence behind the AST classification.
        if (!config.getString(key("service_account_key_file"), "").empty())
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "A dynamic GCS disk created from user SQL may not use `service_account_key_file`, which would make "
                "the server read an arbitrary local file path. Configure `service_account_key_file` on a "
                "server-managed disk in the server configuration instead.");

        /// Without an `include`, the resolved credentials are the literal ones the pre-resolution checks saw,
        /// unless those checks could not tell that the backend is GCS: its type is supplied by `from_env`,
        /// `from_zk` or a `${key}` property reference that only resolves here.
        if (!info.has_include && !info.has_indirect_backend_type)
            continue;

        /// The other credential fields are allowed only when the SQL definition itself supplied them as literal
        /// values on the disk root; a value resolved from the `include` -- including any credential field on an
        /// `include`-created `locations` child, which the AST cannot vouch for -- is server-managed auth material.
        /// See `resolvedGCSCredentialIsVouchedFor` for why the resolved value is compared with the literal one.
        const bool is_root = prefix.empty();
        auto resolved_is_foreign = [&](const String & field)
        {
            return !config.getString(key(field), "").empty()
                && !resolvedGCSCredentialIsVouchedFor(config, prefix, is_root, info, field);
        };

        const bool has_foreign_credential_field = resolved_is_foreign("service_account_key")
            || resolved_is_foreign("access_token") || resolved_is_foreign("google_adc_client_id")
            || resolved_is_foreign("google_adc_client_secret") || resolved_is_foreign("google_adc_refresh_token")
            || resolved_is_foreign("google_adc_token_uri");
        if (has_foreign_credential_field)
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "A dynamic GCS disk created from user SQL may not take credential fields (`service_account_key`, "
                "`access_token`, or `google_adc_*`, including the `google_adc_token_uri` the refresh token is "
                "sent to) from an included configuration, which could resolve server-managed auth material or "
                "redirect the token exchange to a server-chosen endpoint. Provide the values as literals in the "
                "SQL definition, or configure the disk in the server configuration instead.");

        Poco::Util::AbstractConfiguration::Keys backend_keys;
        config.keys(prefix.empty() ? "" : prefix.substr(0, prefix.size() - 1), backend_keys);
        const bool has_included_header = std::any_of(backend_keys.begin(), backend_keys.end(), [&](const String & name)
        {
            if (!name.starts_with("header") && !name.starts_with("access_header"))
                return false;

            const auto it = info.ast_gcs_headers.find(name);
            return it == info.ast_gcs_headers.end() || config.getString(key(name), "") != it->second;
        });
        if (has_included_header)
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "A dynamic native GCS disk created from user SQL may not take `header` or `access_header` from "
                "an included configuration, which could contain server-managed authentication material. Provide "
                "the header as a literal value in the SQL definition. This remains disallowed even when "
                "`s3_allow_server_credentials_in_user_queries` is enabled, because an opt-in represented only "
                "by the creating session cannot be persisted for an included header.");

        if (!context->shouldRestrictUserQueryS3Credentials() || info.restriction_exempt)
            continue;

        /// Either anonymous form is safe regardless of its provenance; an explicit native credential is safe only
        /// on the root and only when the literal SQL AST vouched for every selected credential field.
        if (resolvedGCSBackendIsRestricted(config, prefix, is_root, info))
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "A dynamic native GCS disk created from user SQL that uses `include` may not use Application Default "
                "Credentials, because they can resolve the server's identity. Provide `service_account_key`, "
                "`google_adc_*` refresh-token credentials, `no_sign_request` or `use_environment_credentials = 0` as "
                "literal values in the SQL definition, or enable `s3_allow_server_credentials_in_user_queries` "
                "(`access_token` is not supported for a disk: its long-lived client cannot renew a bearer token)");
    }
}

#if USE_AZURE_BLOB_STORAGE
namespace
{

/// The Azure backends of a dynamic disk, at the same prefixes `registerDiskObjectStorage` passes to the object storage factory.
std::vector<String> getAzureDiskPrefixes(const Poco::Util::AbstractConfiguration & config)
{
    std::vector<String> prefixes{""};
    if (config.has(".locations"))
    {
        Poco::Util::AbstractConfiguration::Keys locations;
        config.keys(".locations", locations);
        for (const auto & location : locations)
            prefixes.push_back(".locations." + location);
    }

    std::erase_if(prefixes, [&](const String & prefix)
    {
        const String type = config.has(prefix + ".object_storage_type")
            ? config.getString(prefix + ".object_storage_type")
            : config.getString(prefix + ".type", "");
        return !type.starts_with("azure");
    });
    return prefixes;
}

AzureBlobStorage::ConnectionParams getAzureDiskConnectionParams(
    const Poco::Util::AbstractConfiguration & config, const String & prefix, bool anonymous_fallback)
{
    return AzureBlobStorage::ConnectionParams
    {
        .endpoint = AzureBlobStorage::processEndpoint(config, prefix),
        .auth_method = AzureBlobStorage::getAuthMethod(config, prefix),
        .client_options = {},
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
    for (const auto & prefix : getAzureDiskPrefixes(config))
        if (getAzureDiskConnectionParams(config, prefix, /*anonymous_fallback=*/ true).checkOrDropServerManagedCredentials())
            return true;
#endif
    return false;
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
    const auto prefixes = getAzureDiskPrefixes(config);
    if (prefixes.empty())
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
    for (const auto & prefix : prefixes)
        getAzureDiskConnectionParams(config, prefix, anonymous_fallback).checkOrDropServerManagedCredentials();
#endif
}

bool diskUsesServerCredentials(const Poco::Util::AbstractConfiguration & config, const DynamicS3DiskCredentialInfo & info)
{
    if (info.uses_server_credentials || azureDiskUsesServerIdentity(config))
        return true;
    /// Every backend counts, because a multi-location disk writes to all of them.
    return resolvedDiskConfigReliesOnServerCredentials(config, info);
}

DiskConfigurationPtr getDiskConfigurationFromAST(const ASTs & disk_args, ContextPtr context)
{
    DynamicS3DiskCredentialInfo info;
    auto xml_document = getDiskConfigurationFromASTImpl(disk_args, context, /* is_loading_from_existing_metadata = */ false, &info);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> conf(new Poco::Util::XMLConfiguration());
    conf->load(xml_document);
    validateResolvedGCSDiskCredentials(*conf, context, /* is_loading_from_existing_metadata = */ false, info);
    /// This path does not resolve `include`, so there is no post-resolution check; only honor the
    /// pre-resolution decision.
    if (info.load_anonymously)
        forceAnonymousS3DiskConfig(*conf, info);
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
