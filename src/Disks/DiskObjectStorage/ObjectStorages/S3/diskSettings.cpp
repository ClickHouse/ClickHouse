#include <memory>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/diskSettings.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <boost/algorithm/string/predicate.hpp>
#include <Common/logger_useful.h>
#include <Common/Macros.h>
#include <Common/Throttler.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/ProxyConfigurationResolverProvider.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Core/ServerSettings.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Disks/DiskFactory.h>

#include <aws/core/client/DefaultRetryStrategy.h>
#include <base/getFQDNOrHostName.h>
#include <IO/S3Common.h>
#include <IO/S3/Client.h>
#include <IO/S3/Credentials.h>

#include <IO/S3Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <Disks/DiskLocal.h>
#include <Parsers/StorageID.h>
#include <Common/Logger.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_s3_requests_logging;
    extern const SettingsUInt64 s3_max_redirects;
    extern const SettingsUInt64 s3_retry_attempts;
    extern const SettingsBool s3_slow_all_threads_after_network_error;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 s3_max_redirects;
    extern const ServerSettingsUInt64 s3_retry_attempts;
    extern const ServerSettingsBool s3_load_table_anonymously_if_credentials_restricted;
}

namespace S3AuthSetting
{
    extern const S3AuthSettingsString access_key_id;
    extern const S3AuthSettingsUInt64 connect_timeout_ms;
    extern const S3AuthSettingsUInt64 expiration_window_seconds;
    extern const S3AuthSettingsBool gcs_issue_compose_request;
    extern const S3AuthSettingsUInt64 http_keep_alive_max_requests;
    extern const S3AuthSettingsUInt64 http_keep_alive_timeout;
    extern const S3AuthSettingsBool no_sign_request;
    extern const S3AuthSettingsString region;
    extern const S3AuthSettingsUInt64 request_timeout_ms;
    extern const S3AuthSettingsSecretString secret_access_key;
    extern const S3AuthSettingsSecretString server_side_encryption_customer_key_base64;
    extern const S3AuthSettingsSecretString session_token;
    extern const S3AuthSettingsBool use_adaptive_timeouts;
    extern const S3AuthSettingsBool use_environment_credentials;
    extern const S3AuthSettingsBool use_insecure_imds_request;
    extern const S3AuthSettingsS3UriStyle uri_style;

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
    extern const S3RequestSettingsUInt64 max_redirects;
    extern const S3RequestSettingsUInt64 retry_attempts;
    extern const S3RequestSettingsUInt64 retry_initial_delay_ms;
    extern const S3RequestSettingsUInt64 retry_max_delay_ms;
    extern const S3RequestSettingsBool slow_all_threads_after_network_error;
    extern const S3RequestSettingsBool enable_request_logging;
}

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

/// `expired_token_retry_timeout_ms` of the clients with a ready credentials provider. Shorter than the default of
/// `backup_s3_expired_token_retry_timeout_ms`, which waits for credentials that rotate on their own: a provider such as
/// `RefreshableCredentialsProvider` gets new credentials with one request to their source, so if the retry right after it is
/// rejected too, the source keeps giving credentials that S3 rejects, and more retries rarely help.
static constexpr UInt64 CREDENTIALS_PROVIDER_EXPIRED_TOKEN_RETRY_TIMEOUT_MS = 10000;

std::unique_ptr<S3::Client> getClient(
    const std::string & endpoint,
    const S3Settings & settings,
    ContextPtr context,
    bool for_disk_s3,
    std::optional<std::string> opt_disk_name,
    std::optional<std::function<std::shared_ptr<DataLake::IStorageCredentials>()>> refresh_credentials_callback,
    bool is_loading_from_existing_metadata,
    bool force_anonymous_load_fallback,
    bool is_replayed_definition,
    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider)

{
    auto url = S3::URI(endpoint, false, true, settings.auth_settings[S3AuthSetting::uri_style]);
    if (!url.key.ends_with('/'))
        url.key.push_back('/');
    return getClient(url, settings, context, for_disk_s3, std::move(opt_disk_name), std::move(refresh_credentials_callback), is_loading_from_existing_metadata, force_anonymous_load_fallback, is_replayed_definition, std::move(credentials_provider));
}

std::unique_ptr<S3::Client>
getClient(const S3::URI & url, const S3Settings & settings, ContextPtr context, bool for_disk_s3, std::optional<std::string> opt_disk_name, std::optional<std::function<std::shared_ptr<DataLake::IStorageCredentials>()>> refresh_credentials_callback, bool is_loading_from_existing_metadata, bool force_anonymous_load_fallback, bool is_replayed_definition, std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider)
{
    const auto & auth_settings = settings.auth_settings;
    const auto & server_settings = context->getGlobalContext()->getServerSettings();
    const auto & request_settings = settings.request_settings;

    const bool is_s3_express_bucket = S3::isS3ExpressEndpoint(url.endpoint);

    const Settings & local_settings = context->getSettingsRef();

    unsigned int s3_max_redirects = static_cast<unsigned int>(server_settings[ServerSetting::s3_max_redirects]);
    if (request_settings[S3RequestSetting::max_redirects].changed)
        s3_max_redirects = static_cast<unsigned int>(request_settings[S3RequestSetting::max_redirects]);
    else
        // just for compatibility with old setting
        if (!for_disk_s3 && local_settings.isChanged("s3_max_redirects"))
            s3_max_redirects = static_cast<unsigned int>(local_settings[Setting::s3_max_redirects]);

    unsigned int s3_retry_attempts = static_cast<unsigned int>(server_settings[ServerSetting::s3_retry_attempts]);
    if (request_settings[S3RequestSetting::retry_attempts].changed)
        s3_retry_attempts = static_cast<unsigned int>(request_settings[S3RequestSetting::retry_attempts]);
    else
        // just for compatibility with old setting
        if (!for_disk_s3 && local_settings.isChanged("s3_retry_attempts"))
            s3_retry_attempts = static_cast<unsigned int>(local_settings[Setting::s3_retry_attempts]);

    bool s3_slow_all_threads_after_network_error = request_settings[S3RequestSetting::slow_all_threads_after_network_error];
    if (!for_disk_s3 && local_settings.isChanged("s3_slow_all_threads_after_network_error"))
        s3_slow_all_threads_after_network_error = local_settings[Setting::s3_slow_all_threads_after_network_error];

    bool enable_s3_requests_logging = request_settings[S3RequestSetting::enable_request_logging];
    if (!for_disk_s3 && local_settings.isChanged("enable_s3_requests_logging"))
        enable_s3_requests_logging = local_settings[Setting::enable_s3_requests_logging];

    S3::PocoHTTPClientConfiguration::RetryStrategy retry_strategy;
    retry_strategy.max_retries = s3_retry_attempts;
    retry_strategy.initial_delay_ms = static_cast<unsigned int>(request_settings[S3RequestSetting::retry_initial_delay_ms]);
    retry_strategy.max_delay_ms = static_cast<unsigned int>(request_settings[S3RequestSetting::retry_max_delay_ms]);

    S3::PocoHTTPClientConfiguration client_configuration = S3::ClientFactory::instance().createClientConfiguration(
        auth_settings[S3AuthSetting::region].value,
        context->getRemoteHostFilter(),
        s3_max_redirects,
        retry_strategy,
        s3_slow_all_threads_after_network_error,
        /* s3_slow_all_threads_after_retryable_error = */ false,
        enable_s3_requests_logging,
        for_disk_s3 ? HTTPConnectionGroupType::DISK : HTTPConnectionGroupType::STORAGE,
        std::move(opt_disk_name),
        request_settings.request_throttler,
        url.uri.getScheme());

    client_configuration.connectTimeoutMs = auth_settings[S3AuthSetting::connect_timeout_ms];
    client_configuration.requestTimeoutMs = auth_settings[S3AuthSetting::request_timeout_ms];
    client_configuration.http_keep_alive_timeout = auth_settings[S3AuthSetting::http_keep_alive_timeout];
    client_configuration.http_keep_alive_max_requests = auth_settings[S3AuthSetting::http_keep_alive_max_requests];

    client_configuration.http_client = auth_settings[S3AuthSetting::http_client];
    client_configuration.service_account = auth_settings[S3AuthSetting::service_account];
    client_configuration.metadata_service = auth_settings[S3AuthSetting::metadata_service];
    client_configuration.request_token_path = auth_settings[S3AuthSetting::request_token_path];
    client_configuration.google_adc_client_id = auth_settings[S3AuthSetting::google_adc_client_id];
    client_configuration.google_adc_client_secret = auth_settings[S3AuthSetting::google_adc_client_secret];
    client_configuration.google_adc_refresh_token = auth_settings[S3AuthSetting::google_adc_refresh_token];
    client_configuration.google_service_account_key = auth_settings[S3AuthSetting::google_service_account_key];

    client_configuration.endpointOverride = url.endpoint;
    client_configuration.s3_use_adaptive_timeouts = auth_settings[S3AuthSetting::use_adaptive_timeouts];

    if (request_settings.proxy_resolver)
    {
        /*
        * Override proxy configuration for backwards compatibility with old configuration format.
        * */
        client_configuration.per_request_configuration = [=]() { return request_settings.proxy_resolver->resolve(); };
        client_configuration.error_report = [=](const auto & request_config) { request_settings.proxy_resolver->errorReport(request_config); };
    }

    S3::ClientSettings client_settings{
        .use_virtual_addressing = url.is_virtual_hosted_style,
        .gcs_issue_compose_request = auth_settings[S3AuthSetting::gcs_issue_compose_request],
        .is_s3express_bucket = is_s3_express_bucket
    };

    auto credentials_configuration = S3::CredentialsConfiguration
    {
        auth_settings[S3AuthSetting::use_environment_credentials],
        auth_settings[S3AuthSetting::use_insecure_imds_request],
        auth_settings[S3AuthSetting::expiration_window_seconds],
        auth_settings[S3AuthSetting::no_sign_request],
        auth_settings[S3AuthSetting::role_arn],
        auth_settings[S3AuthSetting::role_session_name],
        auth_settings[S3AuthSetting::external_id],
        /*sts_endpoint_override=*/""
    };

    /// Non-disk S3 access (table functions, S3/S3Queue engines, DataLake reads) is user SQL and must not use
    /// server credentials. Server disks may; user dynamic S3 disks are handled earlier in getDiskConfigurationFromAST.
    credentials_configuration.forbid_implicit_credentials = !for_disk_s3 && context->shouldRestrictUserQueryS3Credentials();
    credentials_configuration.use_server_web_identity = auth_settings.use_server_web_identity;

    /// The provider fetches new credentials itself, so they are not also taken from the callback.
    chassert(!(credentials_provider && refresh_credentials_callback));
    if (credentials_provider)
    {
        credentials_configuration.credentials_provider = std::move(credentials_provider);
        /// On `ExpiredToken` the client asks the provider for new credentials and retries, also in the middle of a write.
        client_configuration.expired_token_retry_timeout_ms = CREDENTIALS_PROVIDER_EXPIRED_TOKEN_RETRY_TIMEOUT_MS;
    }

    /// A Google credential counts as explicit below only when the query, a named collection or a BigLake catalog supplied
    /// it (see `S3AuthSettings::google_credentials_explicit`). One merged from the server `<s3>`/endpoint config, e.g.
    /// kept by a table created with `s3_allow_server_credentials_in_user_queries = 1` or merged in again when the client
    /// is rebuilt, is the server's: drop it, so that the `gcp_oauth` client is refused below as one asking for the
    /// server's credentials.
    if (credentials_configuration.forbid_implicit_credentials && !auth_settings.google_credentials_explicit)
    {
        client_configuration.google_adc_client_id.clear();
        client_configuration.google_adc_client_secret.clear();
        client_configuration.google_adc_refresh_token.clear();
        client_configuration.google_service_account_key.clear();
    }

    /// On metadata load, downgrade a now-restricted definition to anonymous (if allowed by the server setting)
    /// so the server starts with the table inaccessible instead of aborting. Also drop a `gcp_oauth` http client
    /// without an explicit ADC triple, else the downgrade would still mint a token with the server's GCP identity.
    /// `force_anonymous_load_fallback` takes the anonymous fallback even when the operator disabled the server
    /// setting (hard-fail mode). It is set only for server-internal tables (e.g. the system log-pipeline
    /// S3Queue tables), which must not abort startup: they load anonymously and are re-credentialed afterwards
    /// by their bootstrap. It is not user-controllable, so it does not weaken the operator's hard-fail choice
    /// for user tables.
    if (credentials_configuration.forbid_implicit_credentials && is_loading_from_existing_metadata
        && (server_settings[ServerSetting::s3_load_table_anonymously_if_credentials_restricted]
            || force_anonymous_load_fallback))
    {
        credentials_configuration.anonymous_fallback_for_server_credentials = true;

        const bool has_explicit_gcp_adc = (!client_configuration.google_adc_client_id.empty()
            && !client_configuration.google_adc_client_secret.empty()
            && !client_configuration.google_adc_refresh_token.empty())
            || !client_configuration.google_service_account_key.empty();
        if (boost::iequals(client_configuration.http_client, "gcp_oauth") && !has_explicit_gcp_adc)
            client_configuration.http_client.clear();
    }

    String access_key_id = auth_settings[S3AuthSetting::access_key_id];
    SecretString secret_access_key = auth_settings[S3AuthSetting::secret_access_key];
    SecretString session_token = auth_settings[S3AuthSetting::session_token];
    auto headers = auth_settings.getHeaders();
    SecretString server_side_encryption_customer_key_base64 = auth_settings[S3AuthSetting::server_side_encryption_customer_key_base64];
    auto server_side_encryption_kms_config = auth_settings.server_side_encryption_kms_config;

    /// When a persistent S3-engine table is downgraded to anonymous on metadata load, drop the request-auth
    /// material merged from the server `<s3>`/endpoint config (generic headers and per-request access headers --
    /// either can carry an `Authorization` -- and the SSE-C/SSE-KMS keys) so they cannot keep authorizing with
    /// the server identity. `auth_settings.headers` is the merged result of the stored definition and the server
    /// config and they cannot be told apart here, so all of them are cleared (the storage is anonymous and
    /// inaccessible anyway). A forced-anonymous dynamic S3 disk already had this material removed from its
    /// resolved config by `forceAnonymousS3DiskConfig`, so this is keyed on the metadata-load fallback only and
    /// must not fire for an ordinary server disk (`for_disk_s3`) that the operator configured `no_sign_request`
    /// with its own headers/encryption keys.
    if (context->shouldRestrictUserQueryS3Credentials()
        && (credentials_configuration.no_sign_request || credentials_configuration.anonymous_fallback_for_server_credentials)
        && is_loading_from_existing_metadata)
    {
        /// Not sent, but still checked on every request: the requests of a stored definition with a forbidden header are refused.
        client_configuration.headers_to_check.assign(headers.begin(), headers.end());
        headers.clear();
        server_side_encryption_customer_key_base64.clear();
        server_side_encryption_kms_config = {};
    }

    /// Not request-auth material, so it survives the metadata-load clear above.
    headers.append(auth_settings.getRequestPayerHeaders());

    if (refresh_credentials_callback)
    {
        auto updated_credentials = (*refresh_credentials_callback)();
        if (updated_credentials)
        {
            if (auto gcs_creds = std::dynamic_pointer_cast<DataLake::GCSCredentials>(updated_credentials))
            {
                /// GCS Bearer token: replace the Authorization header with the refreshed token.
                /// no_sign_request is already set from the initial configuration.
                headers.eraseByName("Authorization");
                headers.push_back({"Authorization", fmt::format("Bearer {}", gcs_creds->getToken())});
            }
            else if (auto s3_creds = std::dynamic_pointer_cast<DataLake::S3Credentials>(updated_credentials))
            {
                access_key_id = s3_creds->getAccessKeyId();
                secret_access_key = s3_creds->getSecretAccessKey();
                session_token = s3_creds->getSessionToken();
                LOG_DEBUG(getLogger("getClient"), "Got new S3 access tokens");
            }
            else
            {
                throw DB::Exception(
                    DB::ErrorCodes::BAD_ARGUMENTS,
                    "Unexpected credentials type for S3 storage");
            }
        }
    }

    /// A stored definition still loads after `http_forbid_headers` bans one of its headers: the client refuses its requests.
    if (!is_replayed_definition)
        context->getHTTPHeaderFilter().checkHeaders(headers);
    client_configuration.headers_to_check.insert(client_configuration.headers_to_check.end(), headers.begin(), headers.end());

    /// `gcp_oauth` adds an `Authorization` header to every request, so it must obey the same filter.
    if (boost::iequals(client_configuration.http_client, "gcp_oauth"))
    {
        HTTPHeaderEntries gcp_oauth_headers{{"Authorization", "Bearer"}};
        if (!is_replayed_definition)
            context->getHTTPHeaderFilter().checkHeaders(gcp_oauth_headers);
        client_configuration.headers_to_check.push_back(gcp_oauth_headers.front());
    }

    if (!client_configuration.headers_to_check.empty())
        client_configuration.http_header_filter = &context->getHTTPHeaderFilter();

    auto shared_cache = S3::ClientCacheRegistry::instance().getOrCreateCacheForKey(url.endpoint, url.bucket);

    return S3::ClientFactory::instance().create(
        client_configuration,
        client_settings,
        access_key_id,
        secret_access_key,
        server_side_encryption_customer_key_base64,
        server_side_encryption_kms_config,
        headers,
        credentials_configuration,
        session_token,
        shared_cache);
}

}

#endif
