#include "config.h"

#if USE_AVRO && USE_SSL && USE_AWS_S3

#include <Databases/DataLake/S3TablesCatalog.h>
#include <Databases/DataLake/AWSV4Signer.h>

#include <Common/Exception.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/S3/Client.h>
#include <IO/S3/URI.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/parseURI.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/String.h>
#include <Poco/URI.h>

#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/auth/signer/AWSAuthV4Signer.h>

#include <mutex>
#include <sstream>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int DATALAKE_DATABASE_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace DB::Setting
{
    extern const SettingsUInt64 s3_max_redirects;
    extern const SettingsUInt64 s3_retry_attempts;
    extern const SettingsBool s3_slow_all_threads_after_network_error;
    extern const SettingsBool enable_s3_requests_logging;
    extern const SettingsUInt64 s3_connect_timeout_ms;
    extern const SettingsUInt64 s3_request_timeout_ms;
}

namespace DB::ServerSetting
{
    extern const ServerSettingsUInt64 s3_max_redirects;
    extern const ServerSettingsUInt64 s3_retry_attempts;
}

namespace DataLake
{

S3TablesCatalog::S3TablesCatalog(
    const String & warehouse_,
    const String & base_url_,
    const String & region_,
    const CatalogSettings & catalog_settings_,
    DB::ContextPtr context_,
    bool allow_server_credentials_in_user_queries_,
    DB::DatabaseDataLakeSnapshotLoadingMode snapshot_loading_mode_)
    : RestCatalog(warehouse_, base_url_, "", "", false, /* flat_namespaces */false, context_, snapshot_loading_mode_)
    , region(region_)
    , storage_endpoint(catalog_settings_.storage_endpoint)
    , signing_service("s3tables")
{
    if (region.empty())
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "S3 Tables catalog requires non-empty `region` setting");

    DB::S3::CredentialsConfiguration creds_config;
    creds_config.use_environment_credentials = true;
    creds_config.role_arn = catalog_settings_.aws_role_arn;
    creds_config.role_session_name = catalog_settings_.aws_role_session_name;

    /// An S3 Tables catalog is created by user SQL, so it must not reuse the server's own credentials unless
    /// that was allowed at CREATE time. The cached catalog holds the global context, whose live setting never
    /// reflects the creating session, so pass the value captured then instead.
    creds_config.forbid_implicit_credentials
        = getContext()->shouldRestrictUserQueryS3Credentials(allow_server_credentials_in_user_queries_);

    const auto & server_settings = getContext()->getGlobalContext()->getServerSettings();
    const DB::Settings & global_settings = getContext()->getGlobalContext()->getSettingsRef();

    int s3_max_redirects = static_cast<int>(server_settings[DB::ServerSetting::s3_max_redirects]);
    if (global_settings.isChanged("s3_max_redirects"))
        s3_max_redirects = static_cast<int>(global_settings[DB::Setting::s3_max_redirects]);

    int s3_retry_attempts = static_cast<int>(server_settings[DB::ServerSetting::s3_retry_attempts]);
    if (global_settings.isChanged("s3_retry_attempts"))
        s3_retry_attempts = static_cast<int>(global_settings[DB::Setting::s3_retry_attempts]);

    bool s3_slow_all_threads_after_network_error = global_settings[DB::Setting::s3_slow_all_threads_after_network_error];
    bool s3_slow_all_threads_after_retryable_error = false;
    bool enable_s3_requests_logging = global_settings[DB::Setting::enable_s3_requests_logging];

    DB::S3::PocoHTTPClientConfiguration poco_config = DB::S3::ClientFactory::instance().createClientConfiguration(
        region,
        getContext()->getRemoteHostFilter(),
        s3_max_redirects,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = static_cast<unsigned>(s3_retry_attempts)},
        s3_slow_all_threads_after_network_error,
        s3_slow_all_threads_after_retryable_error,
        enable_s3_requests_logging,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {});

    Aws::Auth::AWSCredentials credentials{Aws::String(catalog_settings_.aws_access_key_id), Aws::String(catalog_settings_.aws_secret_access_key)};
    credentials_provider = DB::S3::getCredentialsProvider(poco_config, credentials, creds_config);

    signer = std::make_unique<Aws::Client::AWSAuthV4Signer>(
        credentials_provider,
        "s3tables",
        Aws::String(region.data(), region.size()),
        Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Always,
        /* urlEscapePath = */ false);

    /// The signer is fully initialised above, so the virtual `createReadBuffer` reached by
    /// `loadConfig` dispatches to this class's SigV4 implementation.
    CatalogState initial_state;
    initial_state.config = loadConfig(initial_state);

    if (initial_state.config.prefix.empty())
    {
        String encoded_warehouse;
        Poco::URI::encode(warehouse_, "", encoded_warehouse);
        initial_state.config.prefix = encoded_warehouse;
    }

    state.set(std::make_unique<const CatalogState>(std::move(initial_state)));
}

/// S3 Tables only supports a single level of namespaces (no nesting), so we list the root
/// namespaces directly with `listChildNamespaces("")` instead of the base class's recursive
/// `getNamespacesRecursive`.
CatalogTables S3TablesCatalog::getTables() const
{
    auto namespaces = listChildNamespaces("");

    /// Must outlive `runner`: its jobs capture them by reference.
    DB::Names tables;
    std::mutex mutex;

    auto & pool = getContext()->getIcebergCatalogThreadpool();
    DB::ThreadPoolCallbackRunnerLocal<void> runner(pool, DB::ThreadName::DATALAKE_REST_CATALOG);
    runner.reserve(namespaces.size());
    for (const auto & ns : namespaces)
    {
        runner.enqueueAndKeepTrack(
            [&, ns]
            {
                auto tables_in_ns = listTablesInNamespace(ns);
                std::lock_guard lock(mutex);
                std::move(tables_in_ns.begin(), tables_in_ns.end(), std::back_inserter(tables));
            });
    }
    runner.waitForAllToFinishAndRethrowFirstError();

    /// A REST catalog is Iceberg-only, so every listed table is readable.
    CatalogTables result;
    result.reserve(tables.size());
    for (auto & name : tables)
        result.push_back(CatalogTable{.name = std::move(name)});
    return result;
}

bool S3TablesCatalog::tryGetTableMetadata(
    const std::string & namespace_name,
    const std::string & table_name,
    TableMetadata & result) const
{
    if (!RestCatalog::tryGetTableMetadata(namespace_name, table_name, result))
        return false;

    completeTableMetadata(namespace_name, table_name, result);
    return true;
}

bool S3TablesCatalog::tryGetTableDefinition(
    const std::string & namespace_name, const std::string & table_name,
    TableDefinition & result, DB::ContextPtr local_context, const String & timezone_for_timestamptz) const
{
    if (!RestCatalog::tryGetTableDefinition(namespace_name, table_name, result, local_context, timezone_for_timestamptz))
        return false;

    completeTableMetadata(namespace_name, table_name, result.metadata);
    return true;
}

void S3TablesCatalog::completeTableMetadata(
    const std::string & namespace_name, const std::string & table_name, TableMetadata & result) const
{
    /// For S3 Tables the catalog and the underlying data live in AWS S3 under the same
    /// AWS principal, so endpoint/metadata-location normalization and fallback IAM
    /// credential injection must always run - even when the engine was created with
    /// `vended_credentials=0` (which leaves `requiresCredentials()` == false). Otherwise
    /// reads can lose the catalog endpoint/credentials and fail with auth or routing errors.

    /// Credentials are short-lived and must be refreshed as they expire. This method is called
    /// per table access (`DatabaseDataLake::tryGetTableImpl` builds a fresh storage each time and
    /// does not cache the result), so credentials are effectively re-fetched on every use: the
    /// vended path below re-reads them from the catalog via `RestCatalog::tryGetTableMetadata`, and
    /// the IAM fallback calls `credentials_provider->GetAWSCredentials`, which the AWS SDK refreshes
    /// on expiry.
    bool need_credentials = true;
    if (result.hasStorageCredentials())
    {
        auto creds = std::dynamic_pointer_cast<S3Credentials>(result.getStorageCredentials());
        if (creds && !creds->isEmpty())
            need_credentials = false;
    }

    if (need_credentials)
    {
        LOG_DEBUG(log, "S3 Tables: no vended credentials for {}.{}, injecting catalog IAM credentials", namespace_name, table_name);
        auto aws_creds = credentials_provider->GetAWSCredentials();
        result.withStorageCredentials();
        result.setStorageCredentials(std::make_shared<S3Credentials>(
            aws_creds.GetAWSAccessKeyId(), aws_creds.GetAWSSecretKey(), aws_creds.GetSessionToken()));
    }

    if (result.getEndpoint().empty())
    {
        String endpoint = storage_endpoint.empty()
            ? DB::S3::expandRegionToAmazonPath(region)
            : storage_endpoint;
        LOG_DEBUG(log, "S3 Tables: no endpoint for {}.{}, injecting: {}", namespace_name, table_name, endpoint);
        result.setEndpoint(endpoint);
    }

    if (auto props = result.getDataLakeSpecificProperties();
        props && !props->iceberg_metadata_file_location.empty())
    {
        const String & loc = props->iceberg_metadata_file_location;
        auto scheme_end = loc.find("://");
        if (scheme_end != String::npos)
        {
            auto path_start = loc.find('/', scheme_end + 3);
            if (path_start != String::npos)
                props->iceberg_metadata_file_location = loc.substr(path_start + 1);
        }
        result.setDataLakeSpecificProperties(std::move(props));
    }
}

void S3TablesCatalog::dropTable(const String & namespace_name, const String & table_name, bool delete_data) const
{
    /// https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-delete.html
    if (!delete_data)
        throw DB::Exception(
            DB::ErrorCodes::SUPPORT_IS_DISABLED,
            "S3 Tables cannot drop table {}.{} without deleting its data, and `iceberg_delete_data_on_drop` is disabled. "
            "Enable `iceberg_delete_data_on_drop` to drop the table together with its data",
            namespace_name, table_name);

    const auto state_snapshot = state.get();
    const std::string endpoint
        = (getBaseURL(*state_snapshot) / state_snapshot->config.prefix / "namespaces" / namespace_name / "tables" / table_name).string()
        + "?purgeRequested=true";

    Poco::JSON::Object::Ptr request_body = nullptr;
    try
    {
        sendRequest(*state_snapshot, endpoint, request_body, Poco::Net::HTTPRequest::HTTP_DELETE, /* ignore_result */ true, /* allow_retries */ true);
        LOG_INFO(log, "S3 Tables: dropped table {}.{} (purgeRequested=true)", namespace_name, table_name);
    }
    catch (const DB::HTTPException & ex)
    {
        if (ex.getHTTPStatus() == Poco::Net::HTTPResponse::HTTP_NOT_FOUND)
            // 404 is returned by the API when the table does not exist
            LOG_DEBUG(log, "S3 Tables: table {}.{} already does not exist (404 on purge-delete)", namespace_name, table_name);
        else
            throw DB::Exception(DB::ErrorCodes::DATALAKE_DATABASE_ERROR, "Failed to drop table {}", ex.displayText());
    }
}

namespace
{

/// `signRequestWithAWSV4` returns the full set of headers that the AWS SDK kept on
/// the signed request (input headers + signed auth). We only want the SigV4-specific
/// ones here (`Authorization`, `X-Amz-*`); the original request headers are appended
/// separately by the caller. HTTP header names are case-insensitive, and the AWS SDK
/// is free to vary the casing it emits, so compare using `Poco::icompare`.
bool isSigV4AuthHeader(const String & name)
{
    if (Poco::icompare(name, "authorization") == 0)
        return true;
    static constexpr size_t x_amz_prefix_len = 6;
    return name.size() >= x_amz_prefix_len
        && Poco::icompare(name, 0, x_amz_prefix_len, "x-amz-") == 0;
}

DB::HTTPHeaderEntries extractSigV4AuthHeaders(DB::HTTPHeaderEntries && all_signed)
{
    DB::HTTPHeaderEntries auth_headers;
    for (auto & h : all_signed)
    {
        if (isSigV4AuthHeader(h.name))
            auth_headers.push_back(std::move(h));
    }
    return auth_headers;
}

}

DB::ReadWriteBufferFromHTTPPtr S3TablesCatalog::createReadBuffer(
    const CatalogState & catalog_state,
    const std::string & endpoint,
    const Poco::URI::QueryParameters & params,
    const DB::HTTPHeaderEntries & headers,
    const std::optional<DB::HTTPHeaderEntries> & /* auth_headers */) const
{
    const auto & context = getContext();

    /// enable_url_encoding=false to allow using tables with encoded sequences in names like 'foo%2Fbar'
    Poco::URI url = DB::parseURI(getBaseURL(catalog_state) / endpoint, /* enable_url_encoding */ false);
    if (!params.empty())
        url.setQueryParameters(params);

    DB::HTTPHeaderEntries all_signed;
    signRequestWithAWSV4(
        Poco::Net::HTTPRequest::HTTP_GET, url, headers, /* payload */ {},
        *signer, region, signing_service, all_signed);

    auto result_headers = extractSigV4AuthHeaders(std::move(all_signed));
    for (const auto & h : headers)
        result_headers.push_back(h);
    /// The signed headers contain the access key id, region and session token from the database settings.
    context->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(result_headers);

    LOG_DEBUG(log, "Requesting (SigV4): {}", url.toString());

    return DB::BuilderRWBufferFromHTTP(url)
        .withConnectionGroup(DB::HTTPConnectionGroupType::HTTP)
        .withSettings(context->getReadSettings())
        .withTimeouts(DB::ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings()))
        .withHostFilter(&context->getRemoteHostFilter())
        .withHeaders(result_headers)
        .withDelayInit(false)
        .withSkipNotFound(false)
        .create(credentials);
}

String S3TablesCatalog::sendRequest(
    const CatalogState & /* catalog_state */,
    const String & endpoint,
    Poco::JSON::Object::Ptr request_body,
    const String & method,
    bool ignore_result,
    bool allow_retries) const
{
    std::ostringstream oss;  // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    if (request_body)
        request_body->stringify(oss);
    const std::string body_str = DB::removeEscapedSlashes(oss.str());

    const auto & context = getContext();

    DB::ReadWriteBufferFromHTTP::OutStreamCallback out_stream_callback;
    if (!body_str.empty())
    {
        out_stream_callback = [body_str](DB::WriteBuffer & out) { DB::writeString(body_str, out); };
    }

    /// enable_url_encoding=false to allow using tables with encoded sequences in names like 'foo%2Fbar'
    Poco::URI url(endpoint, /* enable_url_encoding */ false);

    DB::HTTPHeaderEntries extra_headers;
    extra_headers.emplace_back("Content-Type", "application/json");

    DB::HTTPHeaderEntries all_signed;
    signRequestWithAWSV4(method, url, extra_headers, body_str, *signer, region, signing_service, all_signed);

    auto headers = extractSigV4AuthHeaders(std::move(all_signed));
    headers.emplace_back("Content-Type", "application/json");
    context->getGlobalContext()->getHTTPHeaderFilter().checkHeaders(headers);

    auto read_settings = context->getReadSettings();
    /// A snapshot commit may succeed even if its response is lost. Replaying it could return HTTP 409,
    /// which the caller would treat as a confirmed rejection and delete files referenced by the committed snapshot.
    /// `max_tries` includes the initial attempt, so 1 disables transport retries.
    if (!allow_retries)
        read_settings.http_settings.max_tries = 1;

    auto wb = DB::BuilderRWBufferFromHTTP(url)
        .withConnectionGroup(DB::HTTPConnectionGroupType::HTTP)
        .withMethod(method)
        .withSettings(read_settings)
        .withTimeouts(DB::ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), context->getServerSettings()))
        .withHostFilter(&context->getRemoteHostFilter())
        .withHeaders(headers)
        .withOutCallback(out_stream_callback)
        .withSkipNotFound(false)
        .create(credentials);

    String response_str;
    if (!ignore_result)
        readJSONObjectPossiblyInvalid(response_str, *wb);
    else
        wb->ignoreAll();
    return response_str;
}

}

#endif
