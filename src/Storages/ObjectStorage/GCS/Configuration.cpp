#include <Storages/ObjectStorage/GCS/Configuration.h>

#if USE_AWS_S3 && USE_GOOGLE_CLOUD

#include <Disks/DiskObjectStorage/ObjectStorages/GCS/GCSObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/GCS/gcsSettings.h>
#include <Disks/IDisk.h>
#include <IO/S3AuthSettings.h>
#include <IO/S3RequestSettings.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Common/Exception.h>

#include <Poco/URI.h>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace S3AuthSetting
{
    extern const S3AuthSettingsBool no_sign_request;
    extern const S3AuthSettingsBool use_environment_credentials;
    extern const S3AuthSettingsString service_account;
    extern const S3AuthSettingsSecretString google_service_account_key;
    extern const S3AuthSettingsString google_adc_client_id;
    extern const S3AuthSettingsSecretString google_adc_client_secret;
    extern const S3AuthSettingsSecretString google_adc_refresh_token;
    extern const S3AuthSettingsString access_key_id;
    extern const S3AuthSettingsSecretString secret_access_key;
    extern const S3AuthSettingsSecretString session_token;
    extern const S3AuthSettingsString role_arn;
    extern const S3AuthSettingsSecretString server_side_encryption_customer_key_base64;
    extern const S3AuthSettingsString http_client;
    extern const S3AuthSettingsString metadata_service;
    extern const S3AuthSettingsString request_token_path;
    extern const S3AuthSettingsUInt64 connect_timeout_ms;
    extern const S3AuthSettingsUInt64 request_timeout_ms;
    extern const S3AuthSettingsUInt64 http_keep_alive_timeout;
    extern const S3AuthSettingsUInt64 http_keep_alive_max_requests;
}

namespace S3RequestSetting
{
    extern const S3RequestSettingsString storage_class_name;
    extern const S3RequestSettingsUInt64 retry_attempts;
    extern const S3RequestSettingsUInt64 max_single_part_upload_size;
}

namespace
{

[[noreturn]] void throwGoogleServiceAccountKeyNotSupported()
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "`google_service_account_key` is not supported by the native GCS backend of the `gcs` table function and the `GCS` "
        "table engine: a service-account key is accepted only in the configuration of a native GCS disk "
        "(`service_account_key`). Use `google_adc_*` refresh-token credentials, Application Default Credentials or `NOSIGN`, "
        "or disable `use_native_gcs` to use it through the S3-compatibility API");
}

}

void StorageGCSConfiguration::fromDisk(const String & disk_name, ASTs & args, ContextPtr context, bool with_structure)
{
    auto disk = context->getDisk(disk_name);
    auto object_storage = disk->getObjectStorage();
    /// Unwrap decorator object storages (e.g. `CachedObjectStorage`) before looking at the backend,
    /// the same way the S3 configuration does: a wrapper exposes the same interface but is a
    /// different type.
    while (auto inner = object_storage->getUnderlying())
        object_storage = std::move(inner);

    if (object_storage->getType() != ObjectStorageType::GCS)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Disk {} is backed by {} object storage, not by native Google Cloud Storage",
            disk_name, object_storage->getType());

    disk_settings = object_storage->getGCSObjectStorageSettings();
    backing_disk_name = disk_name;

    ParseFromDiskResult parsing_result = parseFromDisk(args, with_structure, context, disk->getPath());

    /// The object key of the query is the disk's own prefix followed by the path the query asked for.
    const String key = String(fs::path(disk_settings->key_prefix) / fs::path(parsing_result.path_suffix));
    /// Only the scheme and the authority of the endpoint: an `endpoint_override` may have a path (a gateway in front of
    /// the JSON API), and `S3::URI` would take its first component for the bucket. The native client takes the endpoint
    /// and the bucket from `disk_settings`; the URI provides the namespace of the table (`getNamespace`, the locations
    /// written into Iceberg metadata), which must be the bucket the disk actually reads and writes.
    String endpoint = "https://storage.googleapis.com";
    if (!disk_settings->endpoint_override.empty())
    {
        const Poco::URI endpoint_uri(disk_settings->endpoint_override);
        endpoint = endpoint_uri.getScheme() + "://" + endpoint_uri.getAuthority();
    }
    /// The URI only carries the endpoint and the bucket here. A GCS object name may contain characters
    /// that are URL syntax (`#`, `?`), so the key is percent-encoded for parsing and then restored
    /// verbatim: reading `url.key` back from the parsed URI would address a different object.
    String encoded_key;
    Poco::URI::encode(key, "?#", encoded_key);
    /// The bucket follows the GCS naming rules (a dotted name may be longer than an S3 one).
    url = S3::URI(
        fmt::format("{}/{}/{}", endpoint, disk_settings->bucket, encoded_key),
        /* allow_archive_path_syntax */ false,
        /* keep_presigned_query_parameters */ true,
        S3UriStyle::PATH,
        /* validate_bucket_name */ false);
    S3::URI::validateGCSBucket(url.bucket, url.uri);
    url.key = key;

    /// The native backend takes nothing from here, but the S3 code path this configuration inherits
    /// dereferences `s3_settings` unconditionally.
    s3_settings = std::make_unique<S3Settings>();

    if (parsing_result.format.has_value())
        format = *parsing_result.format;
    if (parsing_result.compression_method.has_value())
        compression_method = *parsing_result.compression_method;
    if (parsing_result.structure.has_value())
        structure = *parsing_result.structure;
    structure_argument_index = parsing_result.structure_argument_index;

    setPathForRead(key);
    setPaths({key});
}

String StorageGCSConfiguration::getDataSourceDescriptionForNamespace(const String & object_namespace) const
{
    if (!disk_settings || disk_settings->endpoint_override.empty())
        return StorageS3Configuration::getDataSourceDescriptionForNamespace(object_namespace);

    const Poco::URI endpoint_uri(disk_settings->endpoint_override);
    String endpoint_path = endpoint_uri.getPath();
    while (endpoint_path.ends_with('/'))
        endpoint_path.pop_back();
    if (endpoint_path.empty())
        return StorageS3Configuration::getDataSourceDescriptionForNamespace(object_namespace);

    /// The path is percent-encoded into the first component, after `@`, which no bucket name contains, so the
    /// description of a gateway cannot be the description of an endpoint without a path and of some bucket and key.
    String encoded_path;
    Poco::URI::encode(endpoint_path, "/@%", encoded_path);
    return std::filesystem::path(
               endpoint_uri.getHost() + ":" + std::to_string(endpoint_uri.getPort()) + "@" + encoded_path)
        / object_namespace;
}

void StorageGCSConfiguration::fromAST(ASTs & args, ContextPtr context, bool with_structure)
{
    StorageS3Configuration::fromAST(args, context, with_structure);

    /// `parseKeyValueArguments` skips everything but the `key = value` pairs, so the positional
    /// arguments, `headers(...)` and `extra_credentials(...)` left in `args` do not get in the way.
    const auto key_value_args = parseKeyValueArguments(args, context);
    auto & auth = s3_settings->auth_settings;

    /// The shared `s3` parser accepts arbitrary trailing `key = value` pairs, so these credential modes of
    /// the native disk configuration would be silently dropped here, and the request would authenticate as
    /// Application Default Credentials or anonymously while the caller believes their credential is in use.
    /// They are only supported in the server-side disk configuration, so reject them instead.
    /// The direct argument parser does not read it, so it is checked here, see `createObjectStorage`.
    if (key_value_args.contains("google_service_account_key"))
        throwGoogleServiceAccountKeyNotSupported();

    for (const char * disk_only_key : {"service_account_key", "service_account_key_file", "access_token"})
    {
        if (key_value_args.contains(disk_only_key))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Argument `{}` is not supported by the `gcs` table function and the `GCS` table engine: "
                "it is only accepted in the configuration of a native GCS disk. "
                "Use `google_adc_*` refresh-token credentials, Application Default Credentials or `NOSIGN`",
                disk_only_key);
    }

    if (auto it = key_value_args.find("google_adc_client_id"); it != key_value_args.end())
        auth[S3AuthSetting::google_adc_client_id] = it->second.safeGet<String>();

    const std::pair<const char *, S3AuthSettingsSecretString> google_adc_secret_settings[] = {
        {"google_adc_client_secret", S3AuthSetting::google_adc_client_secret},
        {"google_adc_refresh_token", S3AuthSetting::google_adc_refresh_token},
    };

    for (const auto & [name, setting] : google_adc_secret_settings)
    {
        if (auto it = key_value_args.find(name); it != key_value_args.end())
            auth[setting] = it->second.safeGet<String>();
    }

    /// The token endpoint the refresh token of the triple is exchanged at. `S3AuthSettings` has no slot for
    /// it (the S3-compatibility path always uses Google's endpoint), so it is kept here. Dropping it would
    /// silently send the refresh token to another host than the one the user named. A named collection
    /// cannot carry it: `validateNamedCollection` rejects the key as unexpected.
    if (auto it = key_value_args.find("google_adc_token_uri"); it != key_value_args.end())
        google_adc_token_uri = it->second.safeGet<String>();

    if (auto it = key_value_args.find("use_environment_credentials"); it != key_value_args.end())
        auth[S3AuthSetting::use_environment_credentials] = it->second.safeGet<UInt64>() != 0;
}

ObjectStoragePtr StorageGCSConfiguration::createObjectStorage(
    ContextPtr context, bool /* is_readonly */, CredentialsConfigurationCallback /* refresh_credentials_callback */)
{
    assertInitialized();

    /// A configuration built from a `disk` setting takes its endpoint and its credentials from that
    /// disk, and the `s3(...)` argument grammar contributed none of them, so none of the credential
    /// translation below applies. The disk definition was already validated when the disk was
    /// created, and reaching a disk by name from a table engine is gated by the
    /// `allowed_disks_for_table_engines` server setting, so the query-level credential check that
    /// guards the SQL surface would only reject legitimate disks here.
    if (disk_settings)
    {
        GCSObjectStorageSettings gcs_settings = *disk_settings;
        gcs_settings.key_prefix = url.key;
        auto disk_client = getGCSClient(gcs_settings, context);
        return std::make_shared<GCSObjectStorage>(
            std::move(disk_client),
            std::move(gcs_settings),
            url.endpoint,
            /* key_generator */ nullptr,
            backing_disk_name);
    }

    GCSObjectStorageSettings gcs_settings;
    gcs_settings.bucket = url.bucket;
    gcs_settings.key_prefix = url.key;
    /// A non-default endpoint (e.g. the GCS emulator) is kept as a REST endpoint override.
    /// The decision is made on the exact parsed endpoint, not on a substring: a host such as
    /// `storage.googleapis.com.evil.example`, `http://storage.googleapis.com`, or a custom port
    /// must stay an override, so the client talks to the same endpoint that the URL validation saw
    /// instead of silently falling back to the real default.
    if (!isDefaultGCSEndpoint(url.endpoint))
        gcs_settings.endpoint_override = url.endpoint;

    /// A presigned URL carries its authentication in the query string (`GoogleAccessId` / `Signature`
    /// / `Expires` for V2, `X-Goog-*` for V4; `S3::URI` deliberately preserves these parameters). The
    /// S3-compatibility path forwards them with every request, but the native client authenticates
    /// with its own credentials and never sends the query parameters, so it would silently replace
    /// the signature the user supplied with the server's ambient Google identity. Fail close instead.
    for (const auto & [query_key, query_value] : url.uri.getQueryParameters())
    {
        if (query_key == "GoogleAccessId" || query_key == "Signature" || query_key == "Expires"
            || query_key == "AWSAccessKeyId" || query_key.starts_with("X-Goog-") || query_key.starts_with("X-Amz-"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Presigned URLs (query parameter `{}`) are not supported by the native GCS backend: "
                "it authenticates with its own credentials and would ignore the URL's signature. "
                "Disable `use_native_gcs` to access the presigned URL through the S3-compatibility API",
                query_key);
    }

    const auto & auth = s3_settings->auth_settings;

    /// The argument grammar is shared with `s3(...)`, so a query or named collection can supply
    /// authentication that only the S3-compatibility path understands (HMAC keys, an STS role,
    /// server-side encryption keys). The native client cannot use any of it: silently discarding it
    /// would make the request authenticate as the server's ambient Google identity (Application
    /// Default Credentials) instead of the credentials the user supplied, and would write data
    /// unencrypted where the user asked for SSE. Fail close instead of changing semantics.
    if (!auth[S3AuthSetting::access_key_id].value.empty()
        || !auth[S3AuthSetting::secret_access_key].value.empty()
        || !auth[S3AuthSetting::session_token].value.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "HMAC key credentials are not supported by the native GCS backend. "
            "Use `google_adc_*` refresh-token credentials, Application Default Credentials or `NOSIGN`, "
            "or disable `use_native_gcs` to access the bucket through the S3-compatibility API");
    if (!auth[S3AuthSetting::role_arn].value.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`role_arn` (STS role assumption) is not supported by the native GCS backend. "
            "Remove it or disable `use_native_gcs` to access the bucket through the S3-compatibility API");
    if (!auth[S3AuthSetting::server_side_encryption_customer_key_base64].value.empty()
        || auth.server_side_encryption_kms_config != S3::ServerSideEncryptionKMSConfig{})
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "S3 server-side encryption settings are not supported by the native GCS backend. "
            "Remove them or disable `use_native_gcs` to access the bucket through the S3-compatibility API");
    /// `storage_class_name` names an S3 storage class (`STANDARD_IA`, `GLACIER_IR`, ...) that the
    /// S3-compatibility path sends with every upload. GCS storage classes are a different set, and the
    /// native `WriteObject` does not set one, so accepting the option would silently store the data in
    /// the bucket's default class instead of the requested tier.
    if (!s3_settings->request_settings[S3RequestSetting::storage_class_name].value.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`storage_class_name` is not supported by the native GCS backend: it uploads objects in the bucket's default "
            "storage class. Remove it or disable `use_native_gcs` to access the bucket through the S3-compatibility API");
    /// The metadata-service OAuth mechanism of the S3-compatibility path (`http_client = gcp_oauth`
    /// with `service_account`, `metadata_service`, `request_token_path`) requests a token for the
    /// *named* service account from a configurable metadata endpoint. Application Default Credentials
    /// only ever use the VM's default service account on the standard metadata server, so falling
    /// through to ADC would silently change the requested identity. Fail close like the checks above.
    ///
    /// `http_client` is rejected together with them, including next to a complete `google_adc_*` triple
    /// where it would select the same authorized-user flow the native client implements: without the
    /// triple it means "mint a token from the server's GCP metadata service", and honouring only one of
    /// the two shapes of one setting is a worse contract than refusing the setting outright. The triple
    /// on its own is the native form, and the message says so.
    if (!auth[S3AuthSetting::http_client].value.empty()
        || !auth[S3AuthSetting::service_account].value.empty()
        || !auth[S3AuthSetting::metadata_service].value.empty()
        || !auth[S3AuthSetting::request_token_path].value.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Metadata-service OAuth settings (`http_client`, `service_account`, `metadata_service`, `request_token_path`) "
            "are not supported by the native GCS backend; it can use a `google_adc_*` refresh-token triple on its own "
            "(remove `http_client`, the triple next to it is used directly), Application Default Credentials "
            "(which cover the default service account of the metadata server) or `NOSIGN`. "
            "Remove them or disable `use_native_gcs` to access the bucket through the S3-compatibility API");

    /// The S3-compatibility path's service-account key (`google_service_account_key`, from a named collection or a
    /// `key = value` argument) has no counterpart on the native SQL surface: the native backend reads a service-account key
    /// only from the configuration of a native GCS disk (`service_account_key`). Ignoring it would authenticate the
    /// request with another credential than the one the caller supplied, so fail closed.
    if (!auth[S3AuthSetting::google_service_account_key].value.empty())
        throwGoogleServiceAccountKeyNotSupported();

    gcs_settings.no_sign_request = auth[S3AuthSetting::no_sign_request];

    /// The `google_adc_*` "authorized user" triple is the one explicit credential the shared argument
    /// grammar carries that the native client can use as is: the transport exchanges the refresh token
    /// for an access token and renews it as it nears expiry, so it survives a query that outlives the
    /// first token (see `ClickHouse::PocoRestAuthorizedUserOption`). `validateGCSRefreshTokenTriple`
    /// below rejects a partially specified triple.
    gcs_settings.google_adc_client_id = auth[S3AuthSetting::google_adc_client_id];
    gcs_settings.google_adc_client_secret = String(std::string_view(auth[S3AuthSetting::google_adc_client_secret].value));
    gcs_settings.google_adc_refresh_token = String(std::string_view(auth[S3AuthSetting::google_adc_refresh_token].value));
    gcs_settings.google_adc_token_uri = google_adc_token_uri;

    /// `use_environment_credentials = 0` means "do not resolve an ambient, server-managed identity".
    /// On the S3-compatibility path a request with no explicit key pair and that flag off goes
    /// unsigned; on the native path the ambient identity is Application Default Credentials, so the
    /// same flag has to suppress those the same way. Silently dropping it would turn an explicit
    /// credential opt-out into "authenticate as the server", which matters most for the shape that
    /// carries it by default: `StorageS3Configuration::fromNamedCollection` sets
    /// `use_environment_credentials = 0` for a collection that only specifies a URL, precisely so it
    /// reads anonymously. The check is on the resolved credential source rather than on the flag
    /// alone, so an explicitly supplied credential still wins -- exactly as it does for S3, where the
    /// flag only decides what happens in the *absence* of one.
    if (!auth[S3AuthSetting::use_environment_credentials]
        && chooseGCSCredentialSource(gcs_settings) == GCSCredentialSource::ApplicationDefault)
        gcs_settings.no_sign_request = true;

    /// The transport knobs of the shared argument grammar are honoured by the native client too:
    /// `headers(...)` plus the `<header>` / `<access_header>` entries of the endpoint configuration
    /// (`getHeaders` decides which of them apply), the HTTP timeouts and the keep-alive policy of the
    /// pooled connections. `max_connections` is not among them: it is obsolete in `S3AuthSettings`
    /// (accepted, but always reset to its default), so only a `gcs` disk section can set it.
    /// Accepting them and then
    /// talking to the endpoint with the transport's own defaults would silently change behavior of a
    /// configuration that switching `use_native_gcs` on is not supposed to affect.
    const auto endpoint_headers = auth.getHeaders();
    gcs_settings.headers.assign(endpoint_headers.begin(), endpoint_headers.end());
    gcs_settings.headers.insert(gcs_settings.headers.end(), headers_from_ast.begin(), headers_from_ast.end());
    gcs_settings.connect_timeout_ms = auth[S3AuthSetting::connect_timeout_ms];
    gcs_settings.request_timeout_ms = auth[S3AuthSetting::request_timeout_ms];
    gcs_settings.http_keep_alive_timeout = auth[S3AuthSetting::http_keep_alive_timeout];
    gcs_settings.http_keep_alive_max_requests = auth[S3AuthSetting::http_keep_alive_max_requests];

    /// The request-rate limits (`s3_max_get_rps`, `s3_max_get_burst`, `s3_max_put_rps`,
    /// `s3_max_put_burst`) are taken from the throttlers the S3 request settings resolved for this
    /// configuration, so the native client is limited exactly like the S3-compatibility client would
    /// be. Only the limits are copied: the native client builds its own token buckets, which count
    /// into the `GCS*RequestThrottler*` profile events rather than the `S3*` ones.
    const auto & request_throttler = s3_settings->request_settings.request_throttler;
    if (const auto & get_throttler = request_throttler.get_throttler)
    {
        gcs_settings.max_get_rps = get_throttler->getMaxSpeed();
        gcs_settings.max_get_burst = get_throttler->getMaxBurst();
    }
    if (const auto & put_throttler = request_throttler.put_throttler)
    {
        gcs_settings.max_put_rps = put_throttler->getMaxSpeed();
        gcs_settings.max_put_burst = put_throttler->getMaxBurst();
    }

    /// The retry budget (`retry_attempts` of an endpoint section or a named collection, `s3_retry_attempts`
    /// of the query) bounds the native client's retry loop as well. Only an explicitly set value is taken:
    /// the default of the S3 request settings is tuned for the AWS SDK's own backoff and would let the
    /// native client retry for far longer than its own default allows.
    const auto & retry_attempts = s3_settings->request_settings[S3RequestSetting::retry_attempts];
    if (retry_attempts.changed)
        gcs_settings.retry_attempts = retry_attempts.value;

    /// Small objects are uploaded by a single request, up to the same size as on the S3-compatibility path.
    gcs_settings.max_single_part_upload_size = s3_settings->request_settings[S3RequestSetting::max_single_part_upload_size];

    validateGCSRefreshTokenTriple(gcs_settings);
    checkGCSCredentialsAllowedInUserQuery(gcs_settings, context);

    auto client = getGCSClient(gcs_settings, context);
    const auto description = url.endpoint;

    return std::make_shared<GCSObjectStorage>(
        std::move(client),
        std::move(gcs_settings),
        description,
        /* key_generator */ nullptr,
        "StorageGCS");
}

}

#endif
