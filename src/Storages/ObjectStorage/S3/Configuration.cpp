#include <array>
#include <memory>
#include <Storages/ObjectStorage/S3/Configuration.h>

#if USE_AWS_S3
#include <Common/HTTPHeaderFilter.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/ObjectStorage/S3/S3SecretArguments.h>
#include <Storages/StorageURL.h>
#include <Interpreters/Context.h>

#include <IO/S3/getObjectInfo.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Storages/ObjectStorage/S3/S3PositionalArguments.h>

#include <Common/ProxyConfigurationResolverProvider.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/diskSettings.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <IO/S3/RefreshableCredentialsProvider.h>
#include <Databases/DataLake/StorageCredentials.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>

#include <filesystem>
#include <fmt/ranges.h>
#include <Poco/String.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Storages/IPartitionStrategy.h>
#include <Storages/ObjectStorage/Utils.h>
#include <IO/S3/URI.h>
#include <IO/Archives/ArchiveUtils.h>
#include <Common/re2.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_archive_path_syntax;
    extern const SettingsBool s3_create_new_file_on_insert;
    extern const SettingsBool s3_ignore_file_doesnt_exist;
    extern const SettingsUInt64 s3_list_object_keys_size;
    extern const SettingsUInt64 s3_list_object_parallelism;
    extern const SettingsBool s3_skip_empty_files;
    extern const SettingsBool s3_skip_hidden_files;
    extern const SettingsBool s3_truncate_on_insert;
    extern const SettingsBool s3_throw_on_zero_files_match;
    extern const SettingsBool s3_validate_request_settings;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsBool schema_inference_use_cache_for_s3;
    extern const SettingsBool compatibility_s3_presigned_url_query_in_path;
    extern const SettingsS3UriStyle s3_uri_style;
    extern const SettingsString s3_base;
    extern const SettingsBool throw_on_unknown_storage_setting;
}

namespace S3AuthSetting
{
    extern const S3AuthSettingsString access_key_id;
    extern const S3AuthSettingsUInt64 expiration_window_seconds;
    extern const S3AuthSettingsBool no_sign_request;
    extern const S3AuthSettingsSecretString secret_access_key;
    extern const S3AuthSettingsSecretString session_token;
    extern const S3AuthSettingsBool use_environment_credentials;

    extern const S3AuthSettingsString role_arn;
    extern const S3AuthSettingsString role_session_name;
    extern const S3AuthSettingsString external_id;
    extern const S3AuthSettingsString http_client;
    extern const S3AuthSettingsString service_account;
    extern const S3AuthSettingsString metadata_service;
    extern const S3AuthSettingsString request_token_path;
    extern const S3AuthSettingsString google_adc_client_id;
    extern const S3AuthSettingsSecretString google_adc_client_secret;
    extern const S3AuthSettingsSecretString google_adc_refresh_token;
    extern const S3AuthSettingsSecretString google_service_account_key;
}

namespace S3RequestSetting
{
    extern const S3RequestSettingsString storage_class_name;
    extern const S3RequestSettingsString upload_checksum_algorithm;
    extern const S3RequestSettingsString delete_checksum_algorithm;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

[[clang::no_destroy]] static const std::unordered_set<std::string_view> required_configuration_keys =
{
    "url",
};

[[clang::no_destroy]] static const std::unordered_set<std::string_view> optional_configuration_keys =
{
    "format",
    "compression",
    "compression_method",
    "structure",
    "access_key_id",
    "secret_access_key",
    "session_token",
    "filename",
    "use_environment_credentials",
    "max_single_read_retries",
    "min_upload_part_size",
    "upload_part_size_multiply_factor",
    "upload_part_size_multiply_parts_count_threshold",
    "max_single_part_upload_size",
    "max_connections",
    "expiration_window_seconds",
    "no_sign_request",
    "partition_strategy",
    "partition_columns_in_data_file",
    "storage_class_name",
    "storage_class", /// Interchangeable alias for `storage_class_name`, see issue #68551
    "upload_checksum_algorithm",
    "delete_checksum_algorithm",
    "use_idempotency_id",
    /// Private configuration options
    "role_arn", /// for extra_credentials
    "role_session_name", /// for extra_credentials
    "external_id", /// for extra_credentials
    "http_client", /// For GCP
    "metadata_service", /// For GCP
    "service_account", /// For GCP
    "request_token_path", /// For GCP
    "google_adc_client_id", /// For GCP (explicit Application Default Credentials triple)
    "google_adc_client_secret", /// For GCP
    "google_adc_refresh_token", /// For GCP
    "google_service_account_key", /// For GCP (a service account JSON key, an alternative to the ADC triple)
};

SecretArgumentsSpec StorageS3Configuration::getSecretArgumentsSpec() const
{
    return s3TableEngineSecretArguments();
}

String StorageS3Configuration::getDataSourceDescription() const
{
    return getDataSourceDescriptionForNamespace(url.bucket);
}

String StorageS3Configuration::getDataSourceDescriptionForNamespace(const String & object_namespace) const
{
    return std::filesystem::path(url.uri.getHost() + ":" + std::to_string(url.uri.getPort())) / object_namespace;
}

std::string StorageS3Configuration::getPathInArchive() const
{
    if (url.archive_pattern.has_value())
        return url.archive_pattern.value();

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Path {} is not an archive", getRawPath().path);
}

void StorageS3Configuration::check(ContextPtr context)
{
    validateNamespace(url.bucket);
    url.checkRemoteHostFilter(context->getGlobalContext()->getRemoteHostFilter());
    /// A stored definition still loads after `http_forbid_headers` bans one of its headers: its reads and writes are refused.
    if (!is_replayed_definition && !arguments_from_stored_definition)
        context->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(headers_from_ast);
    StorageObjectStorageConfiguration::check(context);
}

void StorageS3Configuration::checkHeaders(ContextPtr context, IObjectStorage & object_storage) const
{
    context->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(headers_from_ast);

    /// The client also sends headers that are not in the definition: the `Authorization` of `gcp_oauth`, the endpoint config.
    if (auto client = object_storage.tryGetS3StorageClient())
    {
        const auto & client_configuration = client->getClientConfiguration();
        if (client_configuration.http_header_filter)
            client_configuration.http_header_filter->checkHeaders(client_configuration.headers_to_check);
    }
}

void StorageS3Configuration::validateNamespace(const String & name) const
{
    S3::URI::validateBucket(name, {});
}

StorageObjectStorageQuerySettings StorageS3Configuration::getQuerySettings(const ContextPtr & context) const
{
    const auto & settings = context->getSettingsRef();
    return StorageObjectStorageQuerySettings{
        .truncate_on_insert = settings[Setting::s3_truncate_on_insert],
        .create_new_file_on_insert = settings[Setting::s3_create_new_file_on_insert],
        .schema_inference_use_cache = settings[Setting::schema_inference_use_cache_for_s3],
        .schema_inference_mode = settings[Setting::schema_inference_mode],
        .skip_empty_files = settings[Setting::s3_skip_empty_files],
        .list_object_keys_size = settings[Setting::s3_list_object_keys_size],
        .throw_on_zero_files_match = settings[Setting::s3_throw_on_zero_files_match],
        .ignore_non_existent_file = settings[Setting::s3_ignore_file_doesnt_exist],
        .list_object_parallelism = settings[Setting::s3_list_object_parallelism],
        .skip_hidden_files = settings[Setting::s3_skip_hidden_files],
    };
}

/// The refresh callback of a catalog as the source of a `RefreshableCredentialsProvider`.
static std::optional<Aws::Auth::AWSCredentials>
fetchCatalogCredentials(const std::function<std::shared_ptr<DataLake::IStorageCredentials>()> & callback)
{
    const auto credentials = callback();
    if (!credentials)
        return std::nullopt;
    const auto * s3_credentials = dynamic_cast<const DataLake::S3Credentials *>(credentials.get());
    if (!s3_credentials)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected credentials type for S3 storage");
    return Aws::Auth::AWSCredentials(
        Aws::String(std::string_view(s3_credentials->getAccessKeyId())),
        Aws::String(std::string_view(s3_credentials->getSecretAccessKey())),
        Aws::String(std::string_view(s3_credentials->getSessionToken())));
}

ObjectStoragePtr StorageS3Configuration::createObjectStorage(ContextPtr context, bool /* is_readonly */, CredentialsConfigurationCallback refresh_credentials_callback) /// NOLINT
{
    assertInitialized();

    if (!headers_from_ast.empty())
        s3_settings->auth_settings.headers.append(headers_from_ast);

    /// The keys that a catalog vended are shared by all clients of the storage through a provider, which gets new keys from the
    /// catalog after S3 rejects them, also in the middle of a write.
    std::shared_ptr<S3::RefreshableCredentialsProvider> credentials_provider;
    const auto & auth_settings = s3_settings->auth_settings;
    const String access_key_id = auth_settings[S3AuthSetting::access_key_id];
    const SecretString secret_access_key = auth_settings[S3AuthSetting::secret_access_key];
    if (refresh_credentials_callback && has_catalog_credentials && !access_key_id.empty()
        && !std::string_view(secret_access_key).empty() && !auth_settings[S3AuthSetting::no_sign_request]
        && auth_settings[S3AuthSetting::http_client].value.empty() && auth_settings[S3AuthSetting::role_arn].value.empty())
    {
        const SecretString session_token = auth_settings[S3AuthSetting::session_token];
        credentials_provider = std::make_shared<S3::RefreshableCredentialsProvider>(
            Aws::Auth::AWSCredentials(
                Aws::String(access_key_id),
                Aws::String(std::string_view(secret_access_key)),
                Aws::String(std::string_view(session_token))),
            [callback = *refresh_credentials_callback] { return fetchCatalogCredentials(callback); });
    }

    auto client = getClient(
        url, *s3_settings, context, /* for_disk_s3 */ false, /*opt_disk_name*/ {}, /*refresh_credentials_callback*/ std::nullopt,
        is_loading_from_existing_metadata, force_anonymous_load_fallback,
        is_replayed_definition || arguments_from_stored_definition, credentials_provider);

    S3ObjectStorage::S3CredentialsRefreshCallback client_refresher;
    if (credentials_provider)
    {
        client_refresher = [credentials_provider, this, context_ = Context::createCopy(context)] () -> std::unique_ptr<S3::Client>
        {
            credentials_provider->refreshNow();
            return getClient(
                url, *s3_settings, context_, /* for_disk_s3 */ false, /*opt_disk_name*/ {}, /*refresh_credentials_callback*/ std::nullopt,
                is_loading_from_existing_metadata, force_anonymous_load_fallback,
                is_replayed_definition || arguments_from_stored_definition, credentials_provider);
        };
    }
    else if (refresh_credentials_callback)
    {
        client_refresher = [refresh_credentials_callback, this, context_ = Context::createCopy(context)] () -> std::unique_ptr<S3::Client>
        {
            return getClient(
                url, *s3_settings, context_, /* for_disk_s3 */ false, /*opt_disk_name*/ {}, refresh_credentials_callback,
                is_loading_from_existing_metadata, force_anonymous_load_fallback,
                is_replayed_definition || arguments_from_stored_definition);
        };
    }
    return std::make_shared<S3ObjectStorage>(
        std::move(client),
        std::make_unique<S3Settings>(*s3_settings),
        url,
        *s3_capabilities,
        /*key_generator=*/nullptr,
        "StorageS3",
        false,
        client_refresher,
        /*client_restricts_server_credentials=*/context->shouldRestrictUserQueryS3Credentials());
}

S3::URI S3StorageParsedArguments::parseURI(const String & url_str, const Settings & settings, String & endpoint_settings_url) const
{
    const bool allow_archive_path_syntax = settings[Setting::allow_archive_path_syntax];
    const bool keep_presigned_query_parameters = !settings[Setting::compatibility_s3_presigned_url_query_in_path];

    if (!recognize_gcs_virtual_hosted_urls)
    {
        S3::URI uri(url_str, allow_archive_path_syntax, keep_presigned_query_parameters, settings[Setting::s3_uri_style]);
        endpoint_settings_url = uri.uri.toString();
        return uri;
    }

    /// The native GCS backend: `https://<bucket>.storage.googleapis.com/<key>` is rewritten to the equivalent
    /// path-style URL of the default GCS endpoint before parsing, so that the bucket is taken from the host (it may
    /// contain dots) and the key from the whole path. The native client always talks to `storage.googleapis.com`.
    /// The scheme, the host and the port are compared as `Poco::URI` normalizes them (the scheme and the host are
    /// case-insensitive), because `S3::URI` and `isDefaultGCSEndpoint` later see the normalized form: a spelling
    /// such as `HTTPS://bucket-a.STORAGE.GOOGLEAPIS.COM` that was not recognized here would be parsed as path-style
    /// and address another bucket at the default endpoint. A non-default scheme or port is not the default
    /// endpoint and is parsed as is. Only the origin is parsed here: the path is kept verbatim for `S3::URI`.
    /// The check applies to the URL after `url_scheme_mappers`, which `S3::URI` applies too: a mapper such as
    /// `gs` -> `https://{bucket}.storage.googleapis.com` produces the virtual-hosted form as well.
    const String mapped_url = S3::URI::applySchemeMapper(url_str);
    if (const size_t scheme_end = mapped_url.find("://"); scheme_end != String::npos)
    {
        const size_t path_begin = std::min(mapped_url.find_first_of("/?#", scheme_end + 3), mapped_url.size());
        const Poco::URI origin(mapped_url.substr(0, path_begin));

        String host = Poco::toLower(origin.getHost());
        if (host.ends_with('.'))
            host.pop_back();

        static constexpr std::string_view default_host_suffix = ".storage.googleapis.com";
        const auto port = origin.getPort();
        if (Poco::toLower(origin.getScheme()) == "https" && (port == 0 || port == 443)
            && host.size() > default_host_suffix.size() && host.ends_with(default_host_suffix))
        {
            if (!origin.getUserInfo().empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "User information is not supported in a GCS URL");

            const String bucket = host.substr(0, host.size() - default_host_suffix.size());
            S3::URI uri(
                fmt::format("https://storage.googleapis.com/{}{}", bucket, std::string_view(mapped_url).substr(path_begin)),
                allow_archive_path_syntax,
                keep_presigned_query_parameters,
                S3UriStyle::PATH,
                /* validate_bucket_name */ false);
            S3::URI::validateGCSBucket(uri.bucket, uri.uri);

            /// The `<s3>` endpoint sections are matched by URL prefix against the URL as the user wrote it, as on
            /// the S3-compatibility path: a section for `https://<bucket>.storage.googleapis.com/` must keep
            /// applying, and one for the canonical endpoint must not take its place.
            const String original_url = allow_archive_path_syntax ? getURIAndArchivePattern(mapped_url).first : mapped_url;
            endpoint_settings_url = Poco::URI(original_url).toString();
            return uri;
        }
    }

    S3::URI uri(
        url_str, allow_archive_path_syntax, keep_presigned_query_parameters, settings[Setting::s3_uri_style], /* validate_bucket_name */ false);
    S3::URI::validateGCSBucket(uri.bucket, uri.uri);
    endpoint_settings_url = uri.uri.toString();
    return uri;
}

/// Request settings which the storage definition (arguments or named collection) takes over the `<s3>` config,
/// see `StorageS3Configuration::getExplicitRequestSettings`.
static constexpr std::array explicit_request_setting_names = {"upload_checksum_algorithm", "delete_checksum_algorithm"};

static constexpr auto key_value_argument_names = std::to_array<std::string_view>({
    "access_key_id", "compression_method", "delete_checksum_algorithm", "format", "no_sign",
    "partition_columns_in_data_file", "partition_strategy", "secret_access_key", "session_token",
    "storage_class", "storage_class_name", "structure", "upload_checksum_algorithm"});

void S3StorageParsedArguments::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    const auto & settings = context->getSettingsRef();
    validateNamedCollection(collection, required_configuration_keys, optional_configuration_keys);

    /// Resolve relative URLs against the `s3_base` setting. When the setting rewrote the URL,
    /// record the resolved value so that `StorageObjectStorageConfiguration::initialize`
    /// materializes it back into the persisted engine args (`url='...'` override), keeping the
    /// persisted DDL independent of `s3_base` at attach time.
    const String raw_collection_url = collection.get<String>("url");
    const String collection_url = StorageURL::resolveURLBase(raw_collection_url, settings[Setting::s3_base].value, "s3_base");
    if (collection_url != raw_collection_url)
    {
        /// Resolving against `s3_base` replaces the stored `url`, which could send the stored credentials to another host.
        checkNamedCollectionOverride(collection, "url", context, s3TableEngineSecretArguments());
        url_overridden_by_base_setting = collection_url;
    }

    auto filename = collection.getOrDefault<String>("filename", "");
    String endpoint_settings_url;
    if (!filename.empty())
        url = parseURI(appendFilenameToNamedCollectionURL(collection_url, filename), settings, endpoint_settings_url);
    else
        url = parseURI(collection_url, settings, endpoint_settings_url);

    const auto & config = context->getConfigRefSlow();

    s3_settings = std::make_unique<S3Settings>();
    /// Not validated: the request settings are replaced with the collection's below.
    s3_settings->loadFromConfigForObjectStorage(
        config, "s3", context->getSettingsRef(), url.uri.getScheme(), /* validate_settings */ false);

    if (auto endpoint_settings = context->getStorageS3Settings().getSettings(endpoint_settings_url, context->getUserName()))
    {
        s3_settings->auth_settings.updateIfChanged(endpoint_settings->auth_settings);
        s3_settings->request_settings.updateIfChanged(endpoint_settings->request_settings);
    }

    /// Under the restriction the collection must fully define its request-auth material, so drop the
    /// headers/access-headers and SSE-C/SSE-KMS keys merged from the server `<s3>`/endpoint config above.
    /// Otherwise a URL-only collection would still send the server's headers (which can include `Authorization`)
    /// or encryption keys to its endpoint, breaking the contract that such a collection reads anonymously. With
    /// the opt-in (`s3_allow_server_credentials_in_user_queries = 1`) the server material is kept.
    if (context->shouldRestrictUserQueryS3Credentials())
        s3_settings->auth_settings.clearServerManagedRequestAuth();

    s3_settings->auth_settings[S3AuthSetting::access_key_id] = collection.getOrDefault<String>("access_key_id", "");
    s3_settings->auth_settings[S3AuthSetting::secret_access_key] = collection.getOrDefault<SecretString>("secret_access_key");
    /// Default to 0 so a URL-only collection reads anonymously instead of using the server's identity; a
    /// collection can still opt in with `use_environment_credentials = 1`.
    s3_settings->auth_settings[S3AuthSetting::use_environment_credentials]
        = collection.getOrDefault<bool>("use_environment_credentials", false);
    s3_settings->auth_settings[S3AuthSetting::no_sign_request] = collection.getOrDefault<bool>("no_sign_request", false);
    s3_settings->auth_settings[S3AuthSetting::expiration_window_seconds]
        = collection.getOrDefault<UInt64>("expiration_window_seconds", S3::DEFAULT_EXPIRATION_WINDOW_SECONDS);
    s3_settings->auth_settings[S3AuthSetting::session_token] = collection.getOrDefault<SecretString>("session_token");

    if (collection.has("partition_strategy"))
    {
        const auto partition_strategy_name = collection.get<std::string>("partition_strategy");
        const auto partition_strategy_type_opt = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(partition_strategy_name, magic_enum::case_insensitive);

        if (!partition_strategy_type_opt)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partition strategy {} is not supported", partition_strategy_name);
        }

        partition_strategy_type = partition_strategy_type_opt.value();
        partition_strategy_was_set = true;
    }

    if (collection.has("partition_columns_in_data_file"))
    {
        partition_columns_in_data_file = collection.get<bool>("partition_columns_in_data_file");
        partition_columns_in_data_file_was_set = true;
    }
    else
        partition_columns_in_data_file = partition_strategy_type != PartitionStrategyFactory::StrategyType::HIVE;
    s3_settings->auth_settings[S3AuthSetting::role_arn] = collection.getOrDefault<String>("role_arn", "");
    s3_settings->auth_settings[S3AuthSetting::role_session_name] = collection.getOrDefault<String>("role_session_name", "");
    s3_settings->auth_settings[S3AuthSetting::external_id] = collection.getOrDefault<String>("external_id", "");

    /// A query-overridden `role_arn` (`s3(collection, role_arn = ...)`) is honored even under the restriction
    /// (STS assume-role is the documented way to grant ClickHouse Cloud access to a private bucket), but it
    /// must not be assumed using the collection's operator-provisioned keys as the STS base. When the same
    /// query did not also supply the base key pair, drop the collection keys so the assume-role call is signed
    /// by the server's ambient identity instead; a `role_arn` from the stored collection definition is left
    /// untouched and keeps the collection's own keys as its base.
    if (context->shouldRestrictUserQueryS3Credentials() && collection.isQueryOverridden("role_arn")
        && !(collection.isQueryOverridden("access_key_id") && collection.isQueryOverridden("secret_access_key")))
    {
        s3_settings->auth_settings[S3AuthSetting::access_key_id] = "";
        s3_settings->auth_settings[S3AuthSetting::secret_access_key] = "";
        s3_settings->auth_settings[S3AuthSetting::session_token] = "";
    }

    /// A query-overridden `role_arn` must not silently inherit the collection's `external_id`: it is the
    /// secret half of the STS triple, tied to the collection's own role, and reusing it with a
    /// query-chosen role could unlock any role whose trust policy gates on that ExternalId. Drop it unless
    /// the query supplied its own.
    if (context->shouldRestrictUserQueryS3Credentials() && collection.isQueryOverridden("role_arn")
        && !collection.isQueryOverridden("external_id"))
        s3_settings->auth_settings[S3AuthSetting::external_id] = "";

    /// When the query supplies its own key pair but no `session_token`, drop any token inherited from the
    /// collection: it was issued for the collection's keys and would be sent with the query's keys instead
    /// (and would break the STS base when a query-supplied `role_arn` is also present). Mirrors the
    /// explicit-URL path in `fromAST`.
    if (collection.isQueryOverridden("access_key_id") && collection.isQueryOverridden("secret_access_key")
        && !collection.isQueryOverridden("session_token"))
        s3_settings->auth_settings[S3AuthSetting::session_token] = "";

    s3_settings->auth_settings[S3AuthSetting::http_client] = collection.getOrDefault<String>("http_client", "");
    s3_settings->auth_settings[S3AuthSetting::service_account] = collection.getOrDefault<String>("service_account", "");
    s3_settings->auth_settings[S3AuthSetting::metadata_service] = collection.getOrDefault<String>("metadata_service", "");
    s3_settings->auth_settings[S3AuthSetting::request_token_path] = collection.getOrDefault<String>("request_token_path", "");
    /// An explicit Google ADC triple or service account key is a user-supplied credential, so `gcp_oauth` with it is allowed.
    s3_settings->auth_settings[S3AuthSetting::google_adc_client_id] = collection.getOrDefault<String>("google_adc_client_id", "");
    s3_settings->auth_settings[S3AuthSetting::google_adc_client_secret] = collection.getOrDefault<SecretString>("google_adc_client_secret");
    s3_settings->auth_settings[S3AuthSetting::google_adc_refresh_token] = collection.getOrDefault<SecretString>("google_adc_refresh_token");
    s3_settings->auth_settings[S3AuthSetting::google_service_account_key] = collection.getOrDefault<SecretString>("google_service_account_key");
    /// The Google credential of a collection (or of the query's key-value arguments) is explicit; the one merged from
    /// the server config above has just been replaced by it.
    s3_settings->auth_settings.google_credentials_explicit
        = !s3_settings->auth_settings[S3AuthSetting::google_service_account_key].value.empty()
        || !s3_settings->auth_settings[S3AuthSetting::google_adc_refresh_token].value.empty();

    format = collection.getOrDefault<String>("format", format);
    if (collection.hasAny({"compression_method", "compression"}))
    {
        compression_method = collection.getOrDefault<String>("compression_method", collection.getOrDefault<String>("compression", "auto"));
        compression_method_user_provided = true;
    }
    structure = collection.getOrDefault<String>("structure", "auto");

    s3_settings->request_settings = S3::S3RequestSettings(collection, settings, /* validate_settings */ true);

    /// The collection already includes query overrides. The storage refreshes its settings from the `<s3>` config,
    /// which must not replace what the collection set.
    for (const auto * name : explicit_request_setting_names)
    {
        if (collection.has(name))
            explicit_request_settings[name] = collection.get<String>(name);
    }

    s3_capabilities = std::make_unique<S3Capabilities>(getCapabilitiesFromConfig(config, "s3"));
}

static ASTPtr extractExtraCredentials(ASTs & args)
{
    for (size_t i = 0; i != args.size(); ++i)
    {
        const auto * ast_function = args[i]->as<ASTFunction>();
        if (ast_function && ast_function->name == "extra_credentials")
        {
            auto credentials = args[i];
            args.erase(args.begin() + i);
            return credentials;
        }
    }
    return nullptr;
}

bool StorageS3Configuration::collectCredentials(ASTPtr maybe_credentials, S3::S3AuthSettings & auth_settings_, ContextPtr local_context)
{
    return S3StorageParsedArguments::collectCredentials(maybe_credentials, auth_settings_, local_context);
}

bool S3StorageParsedArguments::collectCredentials(ASTPtr maybe_credentials, S3::S3AuthSettings & auth_settings_, ContextPtr local_context)
{
    if (!maybe_credentials)
        return false;

    const auto * credentials_ast_function = maybe_credentials->as<ASTFunction>();
    if (!credentials_ast_function || credentials_ast_function->name != "extra_credentials")
        return false;

    const auto * credentials_function_args_expr = assert_cast<const ASTExpressionList *>(credentials_ast_function->arguments.get());
    auto credentials_function_args = credentials_function_args_expr->children;

    for (auto & credential_arg : credentials_function_args)
    {
        const auto * credential_ast = credential_arg->as<ASTFunction>();
        if (!credential_ast || credential_ast->name != "equals")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credentials argument is incorrect");

        auto * credential_args_expr = assert_cast<ASTExpressionList *>(credential_ast->arguments.get());
        auto & credential_args = credential_args_expr->children;
        if (credential_args.size() != 2)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Credentials argument is incorrect: expected 2 arguments, got {}",
                credential_args.size());

        credential_args[0] = evaluateConstantExpressionOrIdentifierAsLiteral(credential_args[0], local_context);
        auto arg_name_value = credential_args[0]->as<ASTLiteral>()->value;
        if (arg_name_value.getType() != Field::Types::Which::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected string as credential name");
        auto arg_name = arg_name_value.safeGet<String>();

        credential_args[1] = evaluateConstantExpressionOrIdentifierAsLiteral(credential_args[1], local_context);
        auto arg_value = credential_args[1]->as<ASTLiteral>()->value;
        if (arg_value.getType() != Field::Types::Which::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected string as credential value");
        else if (arg_name == "role_arn")
            auth_settings_[S3AuthSetting::role_arn] = arg_value.safeGet<String>();
        else if (arg_name == "role_session_name")
            auth_settings_[S3AuthSetting::role_session_name] = arg_value.safeGet<String>();
        else if (arg_name == "external_id")
            auth_settings_[S3AuthSetting::external_id] = arg_value.safeGet<String>();
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid credential argument found: {}", arg_name);
    }

    return true;
}

void S3StorageParsedArguments::fromDisk(const DiskPtr & disk, ASTs & args, ContextPtr context, bool with_structure)
{
    auto object_storage = disk->getObjectStorage();
    /// Unwrap decorator object storages (e.g. `CachedObjectStorage`) before the cast.
    /// `assert_cast` checks `typeid` exactly, so calling it on a wrapper would throw a
    /// LOGICAL_ERROR even though the wrapper exposes the same interface and ultimately
    /// holds an `S3ObjectStorage`. See https://github.com/ClickHouse/ClickHouse/issues/89300.
    while (auto inner = object_storage->getUnderlying())
        object_storage = std::move(inner);
    const auto & s3_object_storage = assert_cast<const S3ObjectStorage &>(*object_storage);
    s3_settings = std::make_unique<S3Settings>();
    *s3_settings = s3_object_storage.getS3Settings();

    ParseFromDiskResult parsing_result = parseFromDisk(args, with_structure, context, disk->getPath());
    {
        String path(s3_object_storage.getURI().uri_str);
        fs::path root = path;
        fs::path suffix = parsing_result.path_suffix;
        url = S3::URI(String(root / suffix));
    }
    if (parsing_result.format.has_value())
        format = *parsing_result.format;
    if (parsing_result.compression_method.has_value())
        compression_method = *parsing_result.compression_method;
    if (parsing_result.structure.has_value())
        structure = *parsing_result.structure;
    path_suffix = parsing_result.path_suffix;
}

namespace
{

/// Whether an ambiguous positional literal is a partition strategy (vs a compression method). Exact enum
/// spellings (incl. uppercase `NONE`) match for backward compatibility; matching is also case-insensitive
/// for real strategies (`hive`), but lowercase `none` is left to mean the `compression_method`.
bool looksLikeExplicitPartitionStrategy(const String & arg)
{
    if (magic_enum::enum_contains<PartitionStrategyFactory::StrategyType>(arg))
        return true;
    const auto strategy = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(arg, magic_enum::case_insensitive);
    return strategy.has_value() && *strategy != PartitionStrategyFactory::StrategyType::NONE;
}

/// Whether a positional argument is a bool literal (`partition_columns_in_data_file`) rather than a
/// `partition_strategy` string. Matches `checkAndGetLiteralArgument<bool>`: a `Bool` or a `UInt64`.
bool looksLikeBoolArgument(const ASTPtr & arg)
{
    const auto * literal = arg ? arg->as<ASTLiteral>() : nullptr;
    if (!literal)
        return false;
    const auto type = literal->value.getType();
    return type == Field::Types::Which::Bool || type == Field::Types::Which::UInt64;
}

}

void S3StorageParsedArguments::fromAST(ASTs & args, ContextPtr context, bool with_structure, bool is_replayed_definition)
{
    auto extra_credentials = extractExtraCredentials(args);

    size_t count = StorageURL::evalArgsAndCollectHeaders(args, headers_from_ast, context);

    ASTs key_value_asts;
    if (auto first_key_value_arg_it = getFirstKeyValueArgument(args);
        first_key_value_arg_it != args.end())
    {
        key_value_asts = ASTs(first_key_value_arg_it, args.end());
        count -= key_value_asts.size();
    }

    if (count == 0 || count > S3StorageParsedArguments::getMaxNumberOfArguments(with_structure))
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Storage S3 requires 1 to {} arguments. All supported signatures:\n{}",
            S3StorageParsedArguments::getMaxNumberOfArguments(with_structure),
            S3StorageParsedArguments::getSignatures(with_structure));

    auto key_value_args = parseKeyValueArguments(key_value_asts, context);
    /// A stored definition keeps loading with the keys it was created with.
    if (!is_replayed_definition)
    {
        const bool throw_on_unknown = context->getSettingsRef()[Setting::throw_on_unknown_storage_setting];
        for (const auto & [key, _] : key_value_args)
        {
            if (std::ranges::find(key_value_argument_names, key) != key_value_argument_names.end()
                || std::ranges::find(extra_key_value_argument_names, key) != extra_key_value_argument_names.end())
                continue;

            if (throw_on_unknown)
            {
                std::vector<std::string_view> known_names(key_value_argument_names.begin(), key_value_argument_names.end());
                known_names.insert(known_names.end(), extra_key_value_argument_names.begin(), extra_key_value_argument_names.end());
                std::ranges::sort(known_names);
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Unexpected key-value argument `{}`: only {} can be passed as key-value arguments. "
                    "Set `throw_on_unknown_storage_setting = 0` to ignore it",
                    key, fmt::join(known_names, ", "));
            }

            LOG_WARNING(
                getLogger("StorageS3Configuration"),
                "Ignoring unknown key-value argument `{}`, because `throw_on_unknown_storage_setting` is disabled",
                key);
        }
    }
    if (key_value_args.contains("structure"))
        with_structure = false;

    const auto & config = context->getConfigRefSlow();
    s3_capabilities = std::make_unique<S3Capabilities>(getCapabilitiesFromConfig(config, "s3"));

    std::unordered_map<std::string_view, size_t> engine_args_to_idx;
    bool no_sign_request = false;

    /// When adding new arguments in the signature don't forget to update addStructureAndFormatToArgsIfNeeded as well.

    /// For 2 arguments we support:
    /// - s3(source, format)
    /// - s3(source, NOSIGN)
    /// We can distinguish them by looking at the 2-nd argument: check if it's NOSIGN or not.
    if (count == 2)
    {
        auto second_arg = checkAndGetLiteralArgument<String>(args[1], "format/NOSIGN");
        if (isS3NoSignArgument(second_arg))
            no_sign_request = true;
        else
            engine_args_to_idx = {{"format", 1}};
    }
    /// For 3 arguments we support:
    /// if with_structure == 0:
    /// - s3(source, NOSIGN, format)
    /// - s3(source, format, compression_method)
    /// - s3(source, access_key_id, secret_access_key)
    /// if with_structure == 1:
    /// - s3(source, NOSIGN, format)
    /// - s3(source, format, structure)
    /// - s3(source, access_key_id, secret_access_key)
    /// We can distinguish them by looking at the 2-nd argument: check if it's NOSIGN or format name.
    else if (count == 3)
    {
        auto second_arg = checkAndGetLiteralArgument<String>(args[1], "format/access_key_id/NOSIGN");
        if (isS3NoSignArgument(second_arg))
        {
            no_sign_request = true;
            engine_args_to_idx = {{"format", 2}};
        }
        else if (isS3FormatArgument(second_arg))
        {
            if (with_structure)
                engine_args_to_idx = {{"format", 1}, {"structure", 2}};
            else
                engine_args_to_idx = {{"format", 1}, {"compression_method", 2}};
        }
        else
            engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}};
    }
    /// For 4 arguments we support:
    /// if with_structure == 0:
    /// - s3(source, access_key_id, secret_access_key, session_token)
    /// - s3(source, access_key_id, secret_access_key, format)
    /// - s3(source, NOSIGN, format, compression_method)
    /// if with_structure == 1:
    /// - s3(source, format, structure, compression_method),
    /// - s3(source, access_key_id, secret_access_key, format),
    /// - s3(source, access_key_id, secret_access_key, session_token)
    /// - s3(source, NOSIGN, format, structure)
    /// We can distinguish them by looking at the 2-nd argument: check if it's a NOSIGN, format name of something else.
    else if (count == 4)
    {
        auto second_arg = checkAndGetLiteralArgument<String>(args[1], "access_key_id/NOSIGN");
        if (isS3NoSignArgument(second_arg))
        {
            no_sign_request = true;
            if (with_structure)
                engine_args_to_idx = {{"format", 2}, {"structure", 3}};
            else
                engine_args_to_idx = {{"format", 2}, {"compression_method", 3}};
        }
        else if (with_structure && (isS3FormatArgument(second_arg)))
        {
            engine_args_to_idx = {{"format", 1}, {"structure", 2}, {"compression_method", 3}};
        }
        else
        {
            auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "session_token/format");
            if (isS3FormatArgument(fourth_arg))
            {
                engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"format", 3}};
            }
            else
            {
                engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}};
            }
        }
    }
    /// For 5 arguments we support:
    /// if with_structure == 0:
    /// - s3(source, access_key_id, secret_access_key, session_token, format)
    /// - s3(source, access_key_id, secret_access_key, format, compression)
    /// if with_structure == 1:
    /// - s3(source, access_key_id, secret_access_key, format, structure)
    /// - s3(source, access_key_id, secret_access_key, session_token, format)
    /// - s3(source, NOSIGN, format, structure, compression_method)
    else if (count == 5)
    {
        if (with_structure)
        {
            auto second_arg = checkAndGetLiteralArgument<String>(args[1], "NOSIGN/access_key_id");
            if (isS3NoSignArgument(second_arg))
            {
                no_sign_request = true;
                engine_args_to_idx = {{"format", 2}, {"structure", 3}, {"compression_method", 4}};
            }
            else
            {
                auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "format/session_token");
                if (isS3FormatArgument(fourth_arg))
                {
                    engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"format", 3}, {"structure", 4}};
                }
                else
                {
                    engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}};
                }
            }
        }
        else
        {
            auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "session_token/format");
            if (isS3FormatArgument(fourth_arg))
            {
                engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"format", 3}, {"compression_method", 4}};
            }
            else
            {
                engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}};
            }
        }
    }
    /// For 6 arguments we support:
    /// if with_structure == 0:
    /// - s3(source, access_key_id, secret_access_key, session_token, format, compression_method)
    /// if with_structure == 1:
    /// - s3(source, access_key_id, secret_access_key, format, structure, compression_method)
    /// - s3(source, access_key_id, secret_access_key, session_token, format, structure)
    else if (count == 6)
    {
        if (with_structure)
        {
            auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "format/session_token");
            if (isS3FormatArgument(fourth_arg))
            {
                engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"format", 3}, {"structure", 4}, {"compression_method", 5}};
            }
            else
            {
                engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"structure", 5}};
            }
        }
        else
        {
            engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"compression_method", 5}};
        }
    }
    /// For 7 arguments we support:
    /// if with_structure == 0:
    /// - s3(source, access_key_id, secret_access_key, session_token, format, compression_method, partition_strategy)
    /// if with_structure == 1:
    /// - s3(source, access_key_id, secret_access_key, session_token, format, structure, partition_strategy)
    /// - s3(source, access_key_id, secret_access_key, session_token, format, structure, compression_method)
    else if (count == 7)
    {
        if (with_structure)
        {
            auto sixth_arg = checkAndGetLiteralArgument<String>(args[6], "compression_method/partition_strategy");
            if (looksLikeExplicitPartitionStrategy(sixth_arg))
            {
                engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"structure", 5}, {"partition_strategy", 6}};
            }
            else
            {
                engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"structure", 5}, {"compression_method", 6}};
            }
        }
        else
        {
            engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"compression_method", 5}, {"partition_strategy", 6}};
        }
    }
    /// For 8 arguments we support:
    /// if with_structure == 0:
    /// - s3(source, access_key_id, secret_access_key, session_token, format, compression_method, partition_strategy, partition_columns_in_data_file)
    /// if with_structure == 1:
    /// - s3(source, access_key_id, secret_access_key, session_token, format, structure, partition_strategy, partition_columns_in_data_file)
    /// - s3(source, access_key_id, secret_access_key, session_token, format, structure, compression_method, partition_strategy)
    else if (count == 8)
    {
        if (with_structure)
        {
            auto sixth_arg = checkAndGetLiteralArgument<String>(args[6], "compression_method/partition_strategy");
            /// A bool last argument means args[6] is the partition strategy; otherwise inspect args[6].
            /// This keeps the valid `(..., 'NONE', 1)` form working.
            if (looksLikeBoolArgument(args[7]) || looksLikeExplicitPartitionStrategy(sixth_arg))
            {
                engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"structure", 5}, {"partition_strategy", 6}, {"partition_columns_in_data_file", 7}};
            }
            else
            {
                engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"structure", 5}, {"compression_method", 6}, {"partition_strategy", 7}};
            }
        }
        else
        {
            engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"compression_method", 5}, {"partition_strategy", 6}, {"partition_columns_in_data_file", 7}};
        }
    }
    /// with_structure == 1:
    ///     s3(source, access_key_id, secret_access_key, session_token, format, structure, compression_method, partition_strategy, partition_columns_in_data_file)
    /// with_structure == 0:
    ///     s3(source, access_key_id, secret_access_key, session_token, format, compression_method, partition_strategy, partition_columns_in_data_file, storage_class_name)
    else if (count == 9)
    {
        if (with_structure)
            engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"structure", 5}, {"compression_method", 6}, {"partition_strategy", 7}, {"partition_columns_in_data_file", 8}};
        else
            engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"compression_method", 5}, {"partition_strategy", 6}, {"partition_columns_in_data_file", 7}, {"storage_class_name", 8}};
    }
    /// with_structure == 1:
    ///     s3(source, access_key_id, secret_access_key, session_token, format, structure, compression_method, partition_strategy, partition_columns_in_data_file, storage_class_name)
    else if (count == 10 && with_structure)
    {
        engine_args_to_idx = {{"access_key_id", 1}, {"secret_access_key", 2}, {"session_token", 3}, {"format", 4}, {"structure", 5}, {"compression_method", 6}, {"partition_strategy", 7}, {"partition_columns_in_data_file", 8}, {"storage_class_name", 9}};
    }

    /// This argument is always the first
    String url_str = checkAndGetLiteralArgument<String>(args[0], "url");

    /// Resolve relative URLs against the `s3_base` setting, and materialize the resolved URL
    /// back into the arguments so that the persisted DDL (`SHOW CREATE TABLE`, DETACH/ATTACH,
    /// server restart) does not depend on the value of `s3_base` at attach time.
    if (String resolved_url = StorageURL::resolveURLBase(url_str, context->getSettingsRef()[Setting::s3_base].value, "s3_base");
        resolved_url != url_str)
    {
        StorageURL::overrideURLInEngineArgs(args, resolved_url, context, /*skip_userinfo=*/ true);
        url_str = std::move(resolved_url);
    }

    String endpoint_settings_url;
    url = parseURI(url_str, context->getSettingsRef(), endpoint_settings_url);

    s3_settings = std::make_unique<S3Settings>();
    /// Validated below, after the endpoint and query settings are applied.
    s3_settings->loadFromConfigForObjectStorage(
        config, "s3", context->getSettingsRef(), url.uri.getScheme(), /* validate_settings */ false);

    /// Drop any role_arn/STS fields from the global `<s3>` config before parsing `extra_credentials`, so only
    /// a query-supplied role_arn remains (a server role_arn would assume the role with the server's identity).
    const bool restrict_server_credentials = context->shouldRestrictUserQueryS3Credentials();
    if (restrict_server_credentials)
        s3_settings->auth_settings.clearRoleArn();

    S3StorageParsedArguments::collectCredentials(extra_credentials, s3_settings->auth_settings, context);

    /// Remember the query-supplied role_arn/STS fields so the per-endpoint `<s3>` merge below cannot replace them.
    const String user_role_arn = s3_settings->auth_settings[S3AuthSetting::role_arn];
    const String user_role_session_name = s3_settings->auth_settings[S3AuthSetting::role_session_name];
    const String user_external_id = s3_settings->auth_settings[S3AuthSetting::external_id];

    if (auto endpoint_settings = context->getStorageS3Settings().getSettings(endpoint_settings_url, context->getUserName()))
    {
        s3_settings->auth_settings.updateIfChanged(endpoint_settings->auth_settings);
        s3_settings->request_settings.updateIfChanged(endpoint_settings->request_settings);
    }

    if (restrict_server_credentials)
    {
        s3_settings->auth_settings[S3AuthSetting::role_arn] = user_role_arn;
        s3_settings->auth_settings[S3AuthSetting::role_session_name] = user_role_session_name;
        s3_settings->auth_settings[S3AuthSetting::external_id] = user_external_id;

        /// Drop any GCP OAuth mechanism inherited from `<s3>` config: the bare-URL `s3(...)` form cannot supply
        /// these fields, so a value here is always server-configured and would mint a server-identity token.
        s3_settings->auth_settings.clearServerManagedGcpOAuth();

        /// The bare-URL `s3(...)` form likewise cannot supply request-auth material, so the headers/access
        /// headers and SSE-C/SSE-KMS keys here come from the server `<s3>`/endpoint config. Drop them so an
        /// anonymous/NOSIGN request does not send the server's `Authorization` header or encryption keys to the
        /// user-chosen endpoint.
        s3_settings->auth_settings.clearServerManagedRequestAuth();
    }

    /// Re-apply user/profile/query-level settings on top, so they take priority over the global <s3> config section.
    s3_settings->request_settings.updateFromSettings(
        context->getSettingsRef(),
        /* if_changed */ true,
        context->getSettingsRef()[Setting::s3_validate_request_settings]);

    if (auto format_value = getFromPositionOrKeyValue<String>("format", args, engine_args_to_idx, key_value_args);
        format_value.has_value())
    {
        format = format_value.value();
    }

    if (auto structure_value = getFromPositionOrKeyValue<String>("structure", args, engine_args_to_idx, key_value_args);
        structure_value.has_value())
    {
        structure = structure_value.value();
    }

    if (auto compression_method_value = getFromPositionOrKeyValue<String>("compression_method", args, engine_args_to_idx, key_value_args);
        compression_method_value.has_value())
    {
        compression_method = compression_method_value.value();
        compression_method_user_provided = true;
    }
    if (auto it = key_value_args.find("compression"); it != key_value_args.end())
        it->second.tryGet(ignored_compression_argument);

    if (auto partition_strategy_value = getFromPositionOrKeyValue<String>("partition_strategy", args, engine_args_to_idx, key_value_args);
        partition_strategy_value.has_value())
    {
        const auto & partition_strategy_name = partition_strategy_value.value();
        const auto partition_strategy_type_opt = magic_enum::enum_cast<PartitionStrategyFactory::StrategyType>(partition_strategy_name, magic_enum::case_insensitive);

        if (!partition_strategy_type_opt.has_value())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Partition strategy {} is not supported", partition_strategy_name);
        }

        partition_strategy_type = partition_strategy_type_opt.value();
        partition_strategy_was_set = true;
    }

    if (auto partition_columns_in_data_file_value = getFromPositionOrKeyValue<bool>("partition_columns_in_data_file", args, engine_args_to_idx, key_value_args);
        partition_columns_in_data_file_value.has_value())
    {
        partition_columns_in_data_file = partition_columns_in_data_file_value.value();
        partition_columns_in_data_file_was_set = true;
    }
    else
        partition_columns_in_data_file = partition_strategy_type != PartitionStrategyFactory::StrategyType::HIVE;

    bool query_provided_access_key_id = false;
    if (auto access_key_id_value = getFromPositionOrKeyValue<String>("access_key_id", args, engine_args_to_idx, key_value_args);
        access_key_id_value.has_value())
    {
        s3_settings->auth_settings[S3AuthSetting::access_key_id] = access_key_id_value.value();
        query_provided_access_key_id = true;
    }

    bool query_provided_secret_access_key = false;
    if (auto secret_access_key_value = getFromPositionOrKeyValue<String>("secret_access_key", args, engine_args_to_idx, key_value_args);
        secret_access_key_value.has_value())
    {
        s3_settings->auth_settings[S3AuthSetting::secret_access_key] = secret_access_key_value.value();
        query_provided_secret_access_key = true;
    }

    bool query_provided_session_token = false;
    if (auto session_token_value = getFromPositionOrKeyValue<String>("session_token", args, engine_args_to_idx, key_value_args);
        session_token_value.has_value())
    {
        s3_settings->auth_settings[S3AuthSetting::session_token] = session_token_value.value();
        query_provided_session_token = true;
    }

    /// When the query supplies its own key pair but no `session_token`, drop any token inherited from the
    /// global/per-endpoint `<s3>` config: the server's temporary token does not belong with the query's keys
    /// (it would be sent to a user-chosen endpoint and breaks otherwise-valid explicit credentials).
    if (query_provided_access_key_id && query_provided_secret_access_key && !query_provided_session_token)
        s3_settings->auth_settings[S3AuthSetting::session_token] = "";

    /// A query-supplied `role_arn` is honored even under the restriction (STS assume-role is the documented
    /// way to grant ClickHouse Cloud access to a private bucket), but it must assume the role with the query's
    /// own base keys or the server's ambient identity, never the server `<s3>`/endpoint static keys (a
    /// confused-deputy STS path). Drop the inherited keys when the query supplied a `role_arn` without its own
    /// key pair, so the assume-role call falls through to the ambient provider chain.
    if (restrict_server_credentials && !String(s3_settings->auth_settings[S3AuthSetting::role_arn]).empty()
        && !(query_provided_access_key_id && query_provided_secret_access_key))
    {
        s3_settings->auth_settings[S3AuthSetting::access_key_id] = "";
        s3_settings->auth_settings[S3AuthSetting::secret_access_key] = "";
        s3_settings->auth_settings[S3AuthSetting::session_token] = "";
    }

    if (no_sign_request)
    {
        s3_settings->auth_settings[S3AuthSetting::no_sign_request] = no_sign_request;
    }
    else if (auto no_sign_value = getFromPositionOrKeyValue<bool>("no_sign", args, {}, key_value_args);
        no_sign_value.has_value())
    {
        s3_settings->auth_settings[S3AuthSetting::no_sign_request] = no_sign_value.value();
    }

    /// `storage_class` is an interchangeable alias for `storage_class_name` (see issue #68551).
    auto storage_class_name = getFromPositionOrKeyValue<String>("storage_class_name", args, engine_args_to_idx, key_value_args);
    if (!storage_class_name.has_value())
        storage_class_name = getFromPositionOrKeyValue<String>("storage_class", args, {}, key_value_args);
    if (storage_class_name.has_value())
    {
        s3_settings->request_settings[S3RequestSetting::storage_class_name] = storage_class_name.value();
    }

    /// Explicit arguments take priority over the `<s3>` config, both here and when the storage refreshes its settings
    /// (see `StorageS3Configuration::getExplicitRequestSettings`).
    /// Writes re-apply the `s3_*` session settings on top, so `s3_upload_checksum_algorithm` still wins for uploads.
    for (const auto * name : explicit_request_setting_names)
    {
        if (auto value = getFromPositionOrKeyValue<String>(name, args, {}, key_value_args); value.has_value())
        {
            s3_settings->request_settings.setByName(name, value.value());
            explicit_request_settings[name] = value.value();
        }
    }

    if (extra_credentials)
        args.push_back(extra_credentials);

     if (context->getSettingsRef()[Setting::s3_validate_request_settings])
         s3_settings->request_settings.validateUploadSettings();
}

static void addStructureAndFormatToArgsIfNeededS3(
    ASTs & args,
    const String & structure_,
    const String & format_,
    ContextPtr context,
    bool with_structure,
    size_t max_number_of_arguments,
    bool is_replayed_definition)
{
    if (auto collection = tryGetNamedCollectionWithOverrides(args, context, s3TableEngineSecretArguments(), true, nullptr, nullptr, nullptr, is_replayed_definition))
    {
        /// In case of named collection, just add key-value pairs "format='...', structure='...'"
        /// at the end of arguments to override existed format and structure with "auto" values.
        if (collection->getOrDefault<String>("format", "auto") == "auto")
        {
            ASTs format_equal_func_args = {make_intrusive<ASTIdentifier>("format"), make_intrusive<ASTLiteral>(format_)};
            auto format_equal_func = makeASTOperator("equals", std::move(format_equal_func_args));
            args.push_back(format_equal_func);
        }
        if (with_structure && collection->getOrDefault<String>("structure", "auto") == "auto")
        {
            ASTs structure_equal_func_args = {make_intrusive<ASTIdentifier>("structure"), make_intrusive<ASTLiteral>(structure_)};
            auto structure_equal_func = makeASTOperator("equals", std::move(structure_equal_func_args));
            args.push_back(structure_equal_func);
        }
    }
    else
    {
        auto extra_credentials = extractExtraCredentials(args);

        HTTPHeaderEntries tmp_headers;

        size_t count = StorageURL::evalArgsAndCollectHeaders(args, tmp_headers, context);

        ASTs key_value_asts;
        auto first_key_value_arg_it = getFirstKeyValueArgument(args);
        if (first_key_value_arg_it != args.end())
        {
            key_value_asts = ASTs(first_key_value_arg_it, args.end());
            count -= key_value_asts.size();
        }

        if (!count)
            return;

        if (count > max_number_of_arguments)
        {
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Expected 1 to {} arguments in table function s3, got {}",
                max_number_of_arguments,
                count);
        }

        auto format_literal = make_intrusive<ASTLiteral>(format_);
        auto structure_literal = make_intrusive<ASTLiteral>(structure_);

        bool format_in_key_value = false;
        bool structure_in_key_value = false;
        for (auto it = first_key_value_arg_it; it != args.end(); ++it)
        {
            const auto & arg = *it;
            const auto * function_ast = arg->as<ASTFunction>();
            if (!function_ast || function_ast->name != "equals")
                continue;

            auto * args_expr = assert_cast<ASTExpressionList *>(function_ast->arguments.get());
            auto & children = args_expr->children;
            if (children.size() != 2)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "Key value argument is incorrect: expected 2 arguments, got {}", children.size());
            }

            auto literal = evaluateConstantExpressionOrIdentifierAsLiteral(children[0], context);

            auto arg_name_value = literal->as<ASTLiteral>()->value;
            if (arg_name_value.getType() != Field::Types::Which::String)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected string as credential name");
            auto arg_name = arg_name_value.safeGet<String>();

            if (arg_name == "format")
            {
                children[1] = format_literal;
                format_in_key_value = true;
            }
            else if (arg_name == "structure")
            {
                children[1] = structure_literal;
                structure_in_key_value = true;
            }
        }

        if (format_in_key_value && structure_in_key_value)
        {
            /// Add extracted extra credentials to the end of the args.
            if (extra_credentials)
                args.push_back(extra_credentials);
            return;
        }
        else if (format_in_key_value && with_structure)
        {
            /// Structure goes right after format, so if format is in key-value,
            /// then structure is required to be key-value.
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected positional arguments to go before key-value arguments");
        }
        else if (structure_in_key_value)
        {
            with_structure = false;
        }

        /// We will return it back at the end.
        args.erase(first_key_value_arg_it, args.end());

        /// s3(s3_url)
        if (count == 1)
        {
            /// Add format=auto before structure argument.
            args.push_back(format_literal);
            if (with_structure)
                args.push_back(structure_literal);
        }
        /// s3(s3_url, format) or
        /// s3(s3_url, NOSIGN)
        /// We can distinguish them by looking at the 2-nd argument: check if it's NOSIGN or not.
        else if (count == 2)
        {
            auto second_arg = checkAndGetLiteralArgument<String>(args[1], "format/NOSIGN");
            /// If there is NOSIGN, add format=auto before structure.
            if (isS3NoSignArgument(second_arg))
                args.push_back(format_literal);
            else if (checkAndGetLiteralArgument<String>(args[1], "format") == "auto")
                args[1] = format_literal;

            if (with_structure)
                args.push_back(structure_literal);
        }
        /// s3(source, format, structure) or
        /// s3(source, access_key_id, secret_access_key) or
        /// s3(source, NOSIGN, format) or
        /// s3(source, format, compression_method)
        /// We can distinguish them by looking at the 2-nd argument: check if it's NOSIGN, format name or neither.
        else if (count == 3)
        {
            auto second_arg = checkAndGetLiteralArgument<String>(args[1], "format/NOSIGN");
            if (isS3NoSignArgument(second_arg))
            {
                if (checkAndGetLiteralArgument<String>(args[2], "format") == "auto")
                    args[2] = format_literal;
                if (with_structure)
                    args.push_back(structure_literal);
            }
            else if (isS3FormatArgument(second_arg))
            {
                if (second_arg == "auto")
                    args[1] = format_literal;
                if (with_structure && checkAndGetLiteralArgument<String>(args[2], "structure") == "auto")
                    args[2] = structure_literal;
            }
            else
            {
                /// Add format and structure arguments.
                args.push_back(format_literal);
                if (with_structure)
                    args.push_back(structure_literal);
            }
        }
        /// s3(source, format, structure, compression_method) or
        /// s3(source, access_key_id, secret_access_key, format) or
        /// s3(source, access_key_id, secret_access_key, session_token) or
        /// s3(source, NOSIGN, format, structure) or
        /// s3(source, NOSIGN, format, compression_method)
        /// We can distinguish them by looking at the 2-nd argument: check if it's NOSIGN, format name or neither.
        else if (count == 4)
        {
            auto second_arg = checkAndGetLiteralArgument<String>(args[1], "format/NOSIGN");
            if (isS3NoSignArgument(second_arg))
            {
                if (checkAndGetLiteralArgument<String>(args[2], "format") == "auto")
                    args[2] = format_literal;
                if (with_structure && checkAndGetLiteralArgument<String>(args[3], "structure") == "auto")
                    args[3] = structure_literal;
            }
            else if (isS3FormatArgument(second_arg))
            {
                if (second_arg == "auto")
                    args[1] = format_literal;
                if (with_structure && checkAndGetLiteralArgument<String>(args[2], "structure") == "auto")
                    args[2] = structure_literal;
            }
            else
            {
                auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "format/session_token");
                if (isS3FormatArgument(fourth_arg))
                {
                    if (checkAndGetLiteralArgument<String>(args[3], "format") == "auto")
                        args[3] = format_literal;
                    if (with_structure)
                        args.push_back(structure_literal);
                }
                else
                {
                    args.push_back(format_literal);
                    if (with_structure)
                        args.push_back(structure_literal);
                }
            }
        }
        /// s3(source, access_key_id, secret_access_key, format, structure) or
        /// s3(source, access_key_id, secret_access_key, session_token, format) or
        /// s3(source, NOSIGN, format, structure, compression_method) or
        /// s3(source, access_key_id, secret_access_key, format, compression)
        /// We can distinguish them by looking at the 2-nd argument: check if it's a NOSIGN keyword name or not.
        else if (count == 5)
        {
            auto second_arg = checkAndGetLiteralArgument<String>(args[1], "format/NOSIGN");
            if (isS3NoSignArgument(second_arg))
            {
                if (checkAndGetLiteralArgument<String>(args[2], "format") == "auto")
                    args[2] = format_literal;
                if (with_structure && checkAndGetLiteralArgument<String>(args[2], "structure") == "auto")
                    args[3] = structure_literal;
            }
            else
            {
                auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "format/session_token");
                if (isS3FormatArgument(fourth_arg))
                {
                    if (checkAndGetLiteralArgument<String>(args[3], "format") == "auto")
                        args[3] = format_literal;
                    if (with_structure && checkAndGetLiteralArgument<String>(args[4], "structure") == "auto")
                        args[4] = structure_literal;
                }
                else
                {
                    if (checkAndGetLiteralArgument<String>(args[4], "format") == "auto")
                        args[4] = format_literal;
                    if (with_structure)
                        args.push_back(structure_literal);
                }
            }
        }
        /// s3(source, access_key_id, secret_access_key, format, structure, compression) or
        /// s3(source, access_key_id, secret_access_key, session_token, format, structure) or
        /// s3(source, access_key_id, secret_access_key, session_token, format, compression_method)
        else if (count == 6)
        {
            /// Without the structure, the fourth argument is always the session token, as `fromAST` reads it.
            auto fourth_arg = checkAndGetLiteralArgument<String>(args[3], "format/session_token");
            if (with_structure && isS3FormatArgument(fourth_arg))
            {
                if (checkAndGetLiteralArgument<String>(args[3], "format") == "auto")
                    args[3] = format_literal;
                if (checkAndGetLiteralArgument<String>(args[4], "structure") == "auto")
                    args[4] = structure_literal;
            }
            else
            {
                if (checkAndGetLiteralArgument<String>(args[4], "format") == "auto")
                    args[4] = format_literal;
                if (with_structure && checkAndGetLiteralArgument<String>(args[5], "format") == "auto")
                    args[5] = structure_literal;
            }
        }
        /// s3(source, access_key_id, secret_access_key, session_token, format, structure, compression_method)
        else
        {
            if (checkAndGetLiteralArgument<String>(args[4], "format") == "auto")
                args[4] = format_literal;
            if (with_structure && checkAndGetLiteralArgument<String>(args[5], "format") == "auto")
                args[5] = structure_literal;
        }

        if (!key_value_asts.empty())
            args.insert(args.end(), std::make_move_iterator(key_value_asts.begin()), std::make_move_iterator(key_value_asts.end()));

        /// Add extracted extra credentials to the end of the args.
        if (extra_credentials)
            args.push_back(extra_credentials);
    }
}

void StorageS3Configuration::initializeFromParsedArguments(S3StorageParsedArguments && parsed_arguments)
{
    StorageObjectStorageConfiguration::initializeFromParsedArguments(parsed_arguments);
    url = std::move(parsed_arguments.url);
    s3_settings = std::move(parsed_arguments.s3_settings);
    explicit_request_settings = std::move(parsed_arguments.explicit_request_settings);
    s3_capabilities = std::move(parsed_arguments.s3_capabilities);
    headers_from_ast = std::move(parsed_arguments.headers_from_ast);
}


void StorageS3Configuration::fromNamedCollection(const NamedCollection & collection, ContextPtr context)
{
    S3StorageParsedArguments parsed_arguments;
    parsed_arguments.recognize_gcs_virtual_hosted_urls = recognize_gcs_virtual_hosted_urls;
    parsed_arguments.fromNamedCollection(collection, context);
    initializeFromParsedArguments(std::move(parsed_arguments));
    setPaths({url.key});
    /// An explicit Google credential is pinned like a key pair, so that the server's `<s3>` and endpoint auth settings are
    /// not merged over it when the client is rebuilt.
    static_configuration = !s3_settings->auth_settings[S3AuthSetting::access_key_id].value.empty()
        || s3_settings->auth_settings[S3AuthSetting::no_sign_request].changed
        || s3_settings->auth_settings.google_credentials_explicit;
}

void StorageS3Configuration::fromDisk(const String & disk_name, ASTs & args, ContextPtr context, bool with_structure)
{
    S3StorageParsedArguments parsed_arguments;
    auto disk = context->getDisk(disk_name);
    parsed_arguments.fromDisk(disk, args, context, with_structure);
    fs::path suffix = parsed_arguments.path_suffix;
    initializeFromParsedArguments(std::move(parsed_arguments));
    if (auto object_storage_disk = std::static_pointer_cast<DiskObjectStorage>(disk); object_storage_disk)
    {
        String path = object_storage_disk->getObjectStorage()->getCommonKeyPrefix();
        fs::path root = path;
        setPathForRead(String(root / suffix));
        setPaths({String(root / suffix)});
    }
}

void StorageS3Configuration::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    S3StorageParsedArguments parsed_arguments;
    parsed_arguments.recognize_gcs_virtual_hosted_urls = recognize_gcs_virtual_hosted_urls;
    parsed_arguments.extra_key_value_argument_names = extra_key_value_argument_names;
    parsed_arguments.fromAST(args, context, with_structure, is_replayed_definition || arguments_from_stored_definition);
    initializeFromParsedArguments(std::move(parsed_arguments));
    setPaths({url.key});
    chassert(s3_settings != nullptr);
    /// The Google credential of a BigLake catalog replaces any Google credential merged from the server `<s3>` and
    /// endpoint config: keeping an inherited one would leave two credential types, which the client refuses.
    if (!biglake_adc_client_id.empty() || !biglake_service_account_key.empty())
    {
        s3_settings->auth_settings.clearServerManagedGcpOAuth();
        s3_settings->auth_settings.google_credentials_explicit = true;
    }
    if (!biglake_adc_client_id.empty())
    {
        s3_settings->auth_settings[S3AuthSetting::http_client] = "gcp_oauth";
        s3_settings->auth_settings[S3AuthSetting::google_adc_client_id] = biglake_adc_client_id;
        s3_settings->auth_settings[S3AuthSetting::google_adc_client_secret] = biglake_adc_client_secret;
        s3_settings->auth_settings[S3AuthSetting::google_adc_refresh_token] = biglake_adc_refresh_token;
    }
    else if (!biglake_service_account_key.empty())
    {
        s3_settings->auth_settings[S3AuthSetting::http_client] = "gcp_oauth";
        s3_settings->auth_settings[S3AuthSetting::google_service_account_key] = biglake_service_account_key;
    }
    /// An explicit Google credential is pinned like a key pair, so that the server's `<s3>` and endpoint auth settings are
    /// not merged over it when the client is rebuilt. One inherited from the server config is not pinned: it follows
    /// the server config, e.g. a rotated key.
    static_configuration = !s3_settings->auth_settings[S3AuthSetting::access_key_id].value.empty()
        || s3_settings->auth_settings[S3AuthSetting::no_sign_request].changed
        || s3_settings->auth_settings.google_credentials_explicit;
}

void StorageS3Configuration::addStructureAndFormatToArgsIfNeeded(
    ASTs & args, const String & structure_, const String & format_, ContextPtr context, bool with_structure)
{
    addStructureAndFormatToArgsIfNeededS3(
        args,
        structure_,
        format_,
        context,
        with_structure,
        S3StorageParsedArguments::getMaxNumberOfArguments(with_structure),
        is_replayed_definition);
}
}

#endif
