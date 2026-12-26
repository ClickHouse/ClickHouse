#include <Storages/BigQuery/BigQueryStorageReadClient.h>

#if USE_BIGQUERY_STORAGE_API

#include <IO/HTTPHeaderEntries.h>
#include <Interpreters/Context.h>
#include <Server/CertificateReloader.h>
#include <Common/Crypto/X509Certificate.h>
#include <Common/Exception.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/ProfileEvents.h>
#include <Common/RemoteHostFilter.h>
#include <Common/StringUtils.h>
#include <Common/config_version.h>
#include <Common/quoteString.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Net/EmbeddedCertificates.h>
#include <Poco/Net/SSLManager.h>
#include <Poco/URI.h>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>

#include <openssl/bio.h>
#include <openssl/pem.h>

#include <google/cloud/bigquery/storage/v1/storage.grpc.pb.h>
#include <grpcpp/channel.h>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/support/channel_arguments.h>

#include <fmt/format.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <mutex>

namespace ProfileEvents
{
    extern const Event BigQueryStorageReadSessions;
    extern const Event BigQueryStorageReadEstimatedBytesScanned;
    extern const Event BigQueryStorageReadStreams;
    extern const Event BigQueryStorageReadStreamResumptions;
    extern const Event BigQueryStorageReadReceivedBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int NETWORK_ERROR;
    extern const int OPENSSL_ERROR;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace bigquery_storage = google::cloud::bigquery::storage::v1;

namespace
{

/// The entries of a directory of CA certificates that OpenSSL looks up: the hash of the subject and a number.
bool isHashedCertificateName(const String & name)
{
    if (name.size() != 10 || name[8] != '.' || !isNumericASCII(name[9]))
        return false;
    for (size_t i = 0; i < 8; ++i)
        if (!isHexDigit(name[i]))
            return false;
    return true;
}

/// The CA certificates that the HTTPS clients of the server trust (`openSSL.client`), in the PEM format: the ones
/// of `caConfig`, the default ones of the system unless `loadDefaultCAFile` is disabled, or the ones embedded into
/// the binary when the system has none. These are the certificates that `system.certificates` lists.
///
/// gRPC verifies a server with the CA certificates that it finds in the system by itself, unless it is given
/// certificates of its own, which then replace those. So it is given these: the endpoint of the Storage Read API
/// is trusted by exactly the certificates the endpoint of the REST API is trusted by.
String trustedCACertificates()
{
    /// The certificates may have been reloaded since the context was created.
    const auto reloaded_paths = CertificateReloader::instance().getCAPaths(Poco::Net::SSLManager::CFG_CLIENT_PREFIX);
    const auto paths = reloaded_paths ? *reloaded_paths : Poco::Net::SSLManager::instance().defaultClientContext()->getCAPaths();

    /// The certificates are parsed and written again instead of copying the files: gRPC stops at the first
    /// thing it cannot parse, and would silently ignore what follows it.
    std::unique_ptr<BIO, decltype(&BIO_free)> bundle(BIO_new(BIO_s_mem()), BIO_free);
    if (!bundle)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "BIO_new failed: {}", getOpenSSLErrors());
    size_t count = 0;
    const auto add = [&](const X509Certificate::List & certificates)
    {
        for (const auto & certificate : certificates)
        {
            if (!PEM_write_bio_X509(bundle.get(), static_cast<X509 *>(certificate)))
                throw Exception(ErrorCodes::OPENSSL_ERROR, "PEM_write_bio_X509 failed: {}", getOpenSSLErrors());
            ++count;
        }
    };
    const auto add_directories = [&](const String & directories)
    {
        /// A list of directories separated by colons, as in `SSL_CERT_DIR`.
        Strings names;
        boost::split(names, directories, boost::is_any_of(":"), boost::token_compress_on);
        for (const auto & name : names)
        {
            if (name.empty() || !std::filesystem::is_directory(name))
                continue;
            for (const auto & entry : std::filesystem::directory_iterator(name))
            {
                if (!entry.is_regular_file() || !isHashedCertificateName(entry.path().filename().string()))
                    continue;
                /// OpenSSL reads an entry when it looks for the issuer with that hash, so an entry that is not a
                /// certificate (a placeholder of zero bytes) breaks nothing there, and must not break anything here.
                try
                {
                    add(X509Certificate::fromFile(entry.path().string()));
                }
                catch (...)
                {
                    LOG_WARNING(
                        getLogger("BigQueryStorageReadClient"),
                        "Cannot read the CA certificate {}: {}", entry.path().string(), getCurrentExceptionMessage(false));
                }
            }
        }
    };

    if (!paths.caLocation.empty())
    {
        if (std::filesystem::is_directory(paths.caLocation))
            add_directories(paths.caLocation);
        else
            add(X509Certificate::fromFile(paths.caLocation));
    }
    if (!paths.caDefaultFile.empty())
        add(X509Certificate::fromFile(paths.caDefaultFile));
    if (!paths.caDefaultDir.empty())
        add_directories(paths.caDefaultDir);
    if (paths.caEmbedded)
        add(X509Certificate::fromBuffer(String(Poco::Net::embeddedCACertificates())));

    /// Without certificates of its own, gRPC would use the ones it finds in the system, which is more than the
    /// server is configured to trust.
    if (!count)
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "The HTTPS clients of the server trust no CA certificates (`openSSL.client.caConfig` is not set and "
            "`openSSL.client.loadDefaultCAFile` is disabled), so the endpoint of the BigQuery Storage Read API cannot be verified");

    char * data = nullptr;
    const auto size = BIO_get_mem_data(bundle.get(), &data);
    if (size <= 0 || !data)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "BIO_get_mem_data failed: {}", getOpenSSLErrors());
    return String(data, static_cast<size_t>(size));
}

/// The server may take long to plan a session over a large table; this is the timeout of the Google clients.
constexpr auto CREATE_READ_SESSION_TIMEOUT = std::chrono::seconds(600);

/// The server does not split a session into more streams than this.
constexpr size_t MAX_STREAM_COUNT = 1000;

/// How long a connection with an open call may be silent before it is probed, and how long the answer is waited for.
constexpr int KEEPALIVE_TIME_MS = 60'000;
constexpr int KEEPALIVE_TIMEOUT_MS = 30'000;

/// A stream that breaks is reopened at the row it stopped at. This is how many times in a row it may break
/// without having returned a single row in between.
constexpr size_t MAX_STREAM_FAILURES_WITHOUT_PROGRESS = 5;
constexpr auto STREAM_RETRY_INITIAL_BACKOFF = std::chrono::milliseconds(100);
constexpr auto STREAM_RETRY_MAX_BACKOFF = std::chrono::seconds(10);

const char * statusCodeName(grpc::StatusCode code)
{
    switch (code)
    {
        case grpc::StatusCode::OK: return "OK";
        case grpc::StatusCode::CANCELLED: return "CANCELLED";
        case grpc::StatusCode::UNKNOWN: return "UNKNOWN";
        case grpc::StatusCode::INVALID_ARGUMENT: return "INVALID_ARGUMENT";
        case grpc::StatusCode::DEADLINE_EXCEEDED: return "DEADLINE_EXCEEDED";
        case grpc::StatusCode::NOT_FOUND: return "NOT_FOUND";
        case grpc::StatusCode::ALREADY_EXISTS: return "ALREADY_EXISTS";
        case grpc::StatusCode::PERMISSION_DENIED: return "PERMISSION_DENIED";
        case grpc::StatusCode::UNAUTHENTICATED: return "UNAUTHENTICATED";
        case grpc::StatusCode::RESOURCE_EXHAUSTED: return "RESOURCE_EXHAUSTED";
        case grpc::StatusCode::FAILED_PRECONDITION: return "FAILED_PRECONDITION";
        case grpc::StatusCode::ABORTED: return "ABORTED";
        case grpc::StatusCode::OUT_OF_RANGE: return "OUT_OF_RANGE";
        case grpc::StatusCode::UNIMPLEMENTED: return "UNIMPLEMENTED";
        case grpc::StatusCode::INTERNAL: return "INTERNAL";
        case grpc::StatusCode::UNAVAILABLE: return "UNAVAILABLE";
        case grpc::StatusCode::DATA_LOSS: return "DATA_LOSS";
        default: return "UNKNOWN";
    }
}

int errorCodeOfStatus(grpc::StatusCode code)
{
    switch (code)
    {
        case grpc::StatusCode::PERMISSION_DENIED: return ErrorCodes::ACCESS_DENIED;
        case grpc::StatusCode::UNAUTHENTICATED: return ErrorCodes::AUTHENTICATION_FAILED;
        case grpc::StatusCode::UNAVAILABLE:
        case grpc::StatusCode::DEADLINE_EXCEEDED: return ErrorCodes::NETWORK_ERROR;
        default: return ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
    }
}

/// A broken connection ends a stream with one of these, and the stream can be continued in a new call.
/// The messages are the ones the Google clients resume a stream on.
bool isStreamResumable(const grpc::Status & status)
{
    if (status.error_code() == grpc::StatusCode::UNAVAILABLE)
        return true;
    if (status.error_code() == grpc::StatusCode::INTERNAL)
    {
        const auto & message = status.error_message();
        return message.contains("RST_STREAM") || message.contains("Received unexpected EOS on DATA frame from server");
    }
    return false;
}

/// The value of a parameter in the `x-goog-request-params` header, which routes a request, is URL-encoded.
String encodeRequestParam(const String & value)
{
    String encoded;
    Poco::URI::encode(value, "/?#@!$&'()*+,;=:", encoded);
    return encoded;
}

/// The project of a service account, from its key. An empty string if the key does not name it.
String projectOfServiceAccountKey(const String & service_account_key)
{
    try
    {
        Poco::JSON::Parser parser;
        auto object = parser.parse(service_account_key).extract<Poco::JSON::Object::Ptr>();
        if (object && object->has("project_id"))
            return object->getValue<String>("project_id");
    }
    catch (const Poco::Exception &) // NOLINT(bugprone-empty-catch)
    {
        /// A key that is not valid JSON is reported when a token is requested with it.
    }
    return {};
}

}

struct BigQueryStorageReadClient::Channel
{
    std::shared_ptr<grpc::Channel> channel;
    std::unique_ptr<bigquery_storage::BigQueryRead::Stub> stub;
};

BigQueryStorageReadClient::BigQueryStorageReadClient(
    const BigQueryConfiguration & configuration_, ContextPtr context_, std::shared_ptr<BigQueryTokenProvider> token_provider_)
    : configuration(configuration_)
    , context(std::move(context_))
    , token_provider(std::move(token_provider_))
    , log(getLogger("BigQueryStorageReadClient"))
{
    const String url = configuration.getStorageApiUrl();
    if (url.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The endpoint of the BigQuery Storage Read API is not known, because `base_url` is not the Google endpoint: "
            "specify it with the `storage_api_url` argument, or disable the setting `bigquery_use_storage_read_api`");

    Poco::URI uri(url);
    /// gRPC reads `%` in a target as URI syntax, so only the characters of a host name and an IP address are accepted:
    /// then `remote_url_allow_hosts` checks the host that is dialed.
    if (!std::ranges::all_of(uri.getHost(), [](char c) { return isAlphaNumericASCII(c) || std::string_view("-._:[]").contains(c); }))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "BigQuery storage_api_url host {} contains characters which gRPC would read as URI syntax. "
            "Specify a plain host name or IP address",
            quoteString(uri.getHost()));
    /// Enforce `remote_url_allow_hosts` before any connection is established: gRPC connects by itself.
    context->getRemoteHostFilter().checkURL(uri);

    use_tls = uri.getScheme() == "https";
    if (use_tls)
    {
        root_certificates = trustedCACertificates();
    }
    const auto & host = uri.getHost();
    /// An IPv6 address is enclosed in brackets in a gRPC target.
    target = (host.contains(':') && !host.starts_with('[')) ? fmt::format("[{}]:{}", host, uri.getPort()) : fmt::format("{}:{}", host, uri.getPort());

    /// A session is created in, and billed to, a project where the caller may create sessions, which is not
    /// necessarily the project of the table: reading a public dataset is billed to the reader.
    if (!configuration.billing_project.empty())
        parent_project = configuration.billing_project;
    else if (configuration.credentials_kind == BigQueryConfiguration::CredentialsKind::ServiceAccountKey)
        parent_project = projectOfServiceAccountKey(String(configuration.service_account_key));
    if (parent_project.empty())
        parent_project = configuration.project;
}

BigQueryStorageReadClient::~BigQueryStorageReadClient() = default;

std::shared_ptr<BigQueryStorageReadClient::Channel> BigQueryStorageReadClient::createChannel() const
{
    /// gRPC is not exception-safe: an allocation inside a call must not throw `MEMORY_LIMIT_EXCEEDED`.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
    grpc::ChannelArguments arguments;
    /// A response with rows can be up to 100 MiB plus the overhead of the message.
    arguments.SetMaxReceiveMessageSize(-1);
    arguments.SetUserAgentPrefix(fmt::format("ClickHouse/{}", VERSION_STRING));
    /// Channels to one target share their connections by default, and all the streams of a query would then be
    /// multiplexed over a single connection, which limits the throughput to what one connection gives.
    arguments.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
    /// A stream is silent while BigQuery scans the rows that the row restriction rejects, which may take long.
    /// A connection that is dropped without a notice in the meantime (by a NAT, for example) would leave the read
    /// waiting forever; with the keepalive it fails, and the stream is continued over a new connection.
    arguments.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, KEEPALIVE_TIME_MS);
    arguments.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, KEEPALIVE_TIMEOUT_MS);

    std::shared_ptr<grpc::ChannelCredentials> credentials;
    if (use_tls)
    {
        grpc::SslCredentialsOptions options;
        options.pem_root_certs = root_certificates;
        credentials = grpc::SslCredentials(options);
    }
    else
        credentials = grpc::InsecureChannelCredentials();

    auto result = std::make_shared<Channel>();
    /// The prefix gRPC adds to a target that is not a URI of one of its resolvers: without it, `unix:443` is a Unix socket.
    result->channel = grpc::CreateCustomChannel("dns:///" + target, credentials, arguments);
    result->stub = bigquery_storage::BigQueryRead::NewStub(result->channel);
    return result;
}

namespace
{

/// The headers of a call: the access token, the project for the quota, and the parameters the request is routed by.
void addCallMetadata(
    grpc::ClientContext & call,
    const BigQueryConfiguration & configuration,
    const ContextPtr & context,
    BigQueryTokenProvider & token_provider,
    bool force_new_token,
    const String & request_params)
{
    HTTPHeaderEntries headers;
    headers.emplace_back("authorization", fmt::format("Bearer {}", token_provider.getToken(context, force_new_token)));
    if (!configuration.billing_project.empty())
        headers.emplace_back("x-goog-user-project", configuration.billing_project);
    headers.emplace_back("x-goog-request-params", request_params);

    /// The same check as for the headers of the REST requests.
    context->getHTTPHeaderFilter().checkHeaders(headers);

    for (const auto & header : headers)
        call.AddMetadata(header.name, String(std::string_view(header.value)));
}

}

BigQueryReadSession BigQueryStorageReadClient::createReadSession(
    const Names & selected_fields, const String & row_restriction, size_t max_stream_count) const
{
    const String table_path = fmt::format("projects/{}/datasets/{}/tables/{}", configuration.project, configuration.dataset, configuration.table);

    bigquery_storage::CreateReadSessionRequest request;
    request.set_parent(fmt::format("projects/{}", parent_project));
    request.set_max_stream_count(static_cast<int>(std::min(max_stream_count, MAX_STREAM_COUNT)));

    auto & session = *request.mutable_read_session();
    session.set_table(table_path);
    session.set_data_format(bigquery_storage::DataFormat::ARROW);
    auto & read_options = *session.mutable_read_options();
    for (const auto & field : selected_fields)
        read_options.add_selected_fields(field);
    if (!row_restriction.empty())
        read_options.set_row_restriction(row_restriction);

    const String request_params = "read_session.table=" + encodeRequestParam(table_path);

    bigquery_storage::ReadSession response;
    grpc::Status status;
    {
        /// Also covers the release of the call and of the channel.
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
        auto channel = createChannel();
        auto do_request = [&](bool force_new_token)
        {
            grpc::ClientContext call;
            call.set_deadline(std::chrono::system_clock::now() + CREATE_READ_SESSION_TIMEOUT);
            addCallMetadata(call, configuration, context, *token_provider, force_new_token, request_params);
            response.Clear();
            status = channel->stub->CreateReadSession(&call, request, &response);
        };

        do_request(/*force_new_token*/ false);
        if (status.error_code() == grpc::StatusCode::UNAUTHENTICATED && token_provider->canRefresh())
        {
            /// The cached token could have expired, retry once with a fresh one.
            LOG_DEBUG(log, "Retrying the creation of a BigQuery read session with a fresh token");
            do_request(/*force_new_token*/ true);
        }
    }

    if (status.error_code() == grpc::StatusCode::PERMISSION_DENIED)
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Cannot create a BigQuery read session for the table `{}.{}.{}` in the project '{}': {}. "
            "Reading through the BigQuery Storage Read API requires the permission `bigquery.readsessions.create` "
            "(the role `roles/bigquery.readSessionUser`) in the project the session is created in and billed to, "
            "in addition to the permission to read the table. That project is the `billing_project` argument if it is "
            "specified, otherwise the project of the service account key, otherwise the project of the table; "
            "a table of another project, such as a public dataset, needs `billing_project`. "
            "To read with the `tabledata.list` method instead, which needs no additional permission "
            "but is slow, disable the setting `bigquery_use_storage_read_api`",
            configuration.project, configuration.dataset, configuration.table, parent_project, status.error_message());

    /// The row restriction is a part of the message: BigQuery refuses a session for a reason that depends on it,
    /// for example for a table that requires a partition filter when the condition on the partitioning column
    /// is not among the ones that are sent.
    if (!status.ok())
        throw Exception(
            errorCodeOfStatus(status.error_code()),
            "Cannot create a BigQuery read session for the table `{}.{}.{}` in the project '{}' ({}): {}: {}",
            configuration.project, configuration.dataset, configuration.table, parent_project,
            row_restriction.empty() ? "no row restriction was sent" : fmt::format("the row restriction sent: {}", row_restriction),
            statusCodeName(status.error_code()), status.error_message());

    if (!response.has_arrow_schema())
        throw Exception(
            ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
            "The BigQuery read session '{}' has no Arrow schema", response.name());

    BigQueryReadSession result;
    result.name = response.name();
    result.arrow_schema = std::move(*response.mutable_arrow_schema()->mutable_serialized_schema());
    result.estimated_total_bytes_scanned = response.estimated_total_bytes_scanned();
    result.estimated_row_count = response.estimated_row_count();
    result.streams.reserve(response.streams_size());
    for (const auto & stream : response.streams())
        result.streams.push_back(stream.name());

    ProfileEvents::increment(ProfileEvents::BigQueryStorageReadSessions);
    ProfileEvents::increment(ProfileEvents::BigQueryStorageReadStreams, result.streams.size());
    if (result.estimated_total_bytes_scanned > 0)
        ProfileEvents::increment(ProfileEvents::BigQueryStorageReadEstimatedBytesScanned, static_cast<UInt64>(result.estimated_total_bytes_scanned));

    return result;
}

struct BigQueryStorageReadClient::Stream::Impl
{
    Impl(const BigQueryStorageReadClient & client_, String stream_name_)
        : configuration(client_.configuration)
        , context(client_.context)
        , token_provider(client_.token_provider)
        , channel(client_.createChannel())
        , stream_name(std::move(stream_name_))
        , request_params("read_stream=" + encodeRequestParam(stream_name))
        , log(client_.log)
    {
    }

    ~Impl()
    {
        /// A call has to be finished; one that is not read to the end is cancelled first.
        if (reader)
        {
            std::shared_ptr<grpc::ClientContext> context_to_cancel;
            {
                std::lock_guard lock(mutex);
                context_to_cancel = call_context;
            }
            if (context_to_cancel)
                context_to_cancel->TryCancel();
            reader->Finish();
        }
    }

    /// Opens the call at the row the stream has been read to.
    void open(bool force_new_token)
    {
        auto new_call_context = std::make_shared<grpc::ClientContext>();
        addCallMetadata(*new_call_context, configuration, context, *token_provider, force_new_token, request_params);

        bigquery_storage::ReadRowsRequest request;
        request.set_read_stream(stream_name);
        request.set_offset(offset);

        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
        {
            std::lock_guard lock(mutex);
            call_context = new_call_context;
            /// `cancel` could have been called before the call was published, and then it found nothing to abort.
            if (cancelled)
                new_call_context->TryCancel();
        }
        reader = channel->stub->ReadRows(new_call_context.get(), request);
    }

    /// Finishes the call and returns its status.
    grpc::Status finish()
    {
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
        auto status = reader->Finish();
        reader.reset();
        std::lock_guard lock(mutex);
        call_context.reset();
        return status;
    }

    bool isCancelled()
    {
        std::lock_guard lock(mutex);
        return cancelled;
    }

    /// Waits before the stream is reopened. Returns false if the stream was cancelled meanwhile.
    bool waitBeforeRetry(std::chrono::milliseconds duration)
    {
        std::unique_lock lock(mutex);
        return !cancel_event.wait_for(lock, duration, [this]() TSA_REQUIRES(mutex) { return cancelled; });
    }

    const BigQueryConfiguration configuration;
    const ContextPtr context;
    const std::shared_ptr<BigQueryTokenProvider> token_provider;
    const std::shared_ptr<Channel> channel;
    const String stream_name;
    const String request_params;
    const LoggerPtr log;

    /// The number of rows received: where to continue the stream from when it breaks.
    Int64 offset = 0;
    bool finished = false;
    size_t failures_without_progress = 0;
    bool retried_with_new_token = false;

    std::mutex mutex;
    std::condition_variable cancel_event;
    bool cancelled TSA_GUARDED_BY(mutex) = false;
    /// The context of the call while it is open, for the cancellation from another thread.
    std::shared_ptr<grpc::ClientContext> call_context TSA_GUARDED_BY(mutex);
    std::unique_ptr<grpc::ClientReader<bigquery_storage::ReadRowsResponse>> reader;
};

BigQueryStorageReadClient::Stream::Stream(const BigQueryStorageReadClient & client_, String stream_name_)
    : impl(std::make_unique<Impl>(client_, std::move(stream_name_)))
{
}

BigQueryStorageReadClient::Stream::~Stream()
{
    /// Finishing and releasing the call allocate, and an exception must not leave a destructor.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
    impl.reset();
}

bool BigQueryStorageReadClient::Stream::read(String & record_batch)
{
    bool force_new_token = false;
    while (!impl->finished)
    {
        if (impl->isCancelled())
            return false;

        if (!impl->reader)
        {
            impl->open(force_new_token);
            force_new_token = false;
        }

        bigquery_storage::ReadRowsResponse response;
        bool received;
        {
            LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
            received = impl->reader->Read(&response);
        }
        if (received)
        {
            /// Only rows are progress: a stream that sends its statistics and breaks, again and again, is not
            /// continued forever.
            if (response.row_count() > 0)
            {
                impl->failures_without_progress = 0;
                impl->retried_with_new_token = false;
            }
            impl->offset += response.row_count();
            /// A response may carry no rows, only the statistics of the stream.
            if (!response.has_arrow_record_batch() || response.arrow_record_batch().serialized_record_batch().empty())
                continue;
            record_batch = std::move(*response.mutable_arrow_record_batch()->mutable_serialized_record_batch());
            ProfileEvents::increment(ProfileEvents::BigQueryStorageReadReceivedBytes, record_batch.size());
            return true;
        }

        const auto status = impl->finish();
        if (status.ok())
        {
            impl->finished = true;
            break;
        }

        /// The call is aborted when the query is cancelled, which is not an error of the stream.
        if (impl->isCancelled())
            return false;

        if (status.error_code() == grpc::StatusCode::UNAUTHENTICATED && impl->token_provider->canRefresh() && !impl->retried_with_new_token)
        {
            /// A stream that is continued after a break may find the cached token expired.
            impl->retried_with_new_token = true;
            force_new_token = true;
            continue;
        }

        ++impl->failures_without_progress;
        if (!isStreamResumable(status) || impl->failures_without_progress > MAX_STREAM_FAILURES_WITHOUT_PROGRESS)
            throw Exception(
                errorCodeOfStatus(status.error_code()),
                "Cannot read the BigQuery stream '{}' at the row {}: {}: {}",
                impl->stream_name, impl->offset, statusCodeName(status.error_code()), status.error_message());

        const auto backoff = std::min<std::chrono::milliseconds>(
            STREAM_RETRY_INITIAL_BACKOFF * (1ULL << (impl->failures_without_progress - 1)), STREAM_RETRY_MAX_BACKOFF);
        LOG_DEBUG(
            impl->log, "The BigQuery stream '{}' broke at the row {} ({}: {}), it will be continued in {} ms",
            impl->stream_name, impl->offset, statusCodeName(status.error_code()), status.error_message(), backoff.count());
        ProfileEvents::increment(ProfileEvents::BigQueryStorageReadStreamResumptions);
        if (!impl->waitBeforeRetry(backoff))
            return false;
    }
    return false;
}

void BigQueryStorageReadClient::Stream::cancel() noexcept
{
    /// Cancelling the call and releasing the context allocate, and an exception must not leave this function.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
    /// Runs in parallel with `read`, which blocks inside the call. The mutex covers only the handover, never the
    /// call itself, and the copy keeps the context alive for the duration of `TryCancel`.
    std::shared_ptr<grpc::ClientContext> context_to_cancel;
    {
        std::lock_guard lock(impl->mutex);
        impl->cancelled = true;
        context_to_cancel = impl->call_context;
    }
    impl->cancel_event.notify_all();
    if (context_to_cancel)
        context_to_cancel->TryCancel();
}

std::unique_ptr<BigQueryStorageReadClient::Stream> BigQueryStorageReadClient::readStream(const String & stream_name) const
{
    return std::make_unique<Stream>(*this, stream_name);
}

}

#endif
