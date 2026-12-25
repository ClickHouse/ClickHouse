#pragma once

#include "config.h"

#if USE_GOOGLE_CLOUD

#include <functional>
#include <memory>
#include <optional>
#include <base/types.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/ProxyConfigurationResolver.h>
#include <IO/HTTPHeaderEntries.h>
#include <IO/S3Defines.h>
#include <Interpreters/Context_fwd.h>

#include <Poco/Net/HTTPClientSession.h>

#include <google/cloud/credentials.h>
#include <google/cloud/storage/client.h>

namespace Poco { class URI; }
namespace Poco::Util { class AbstractConfiguration; }

namespace DB
{

class RemoteHostFilter;

/// Defaults of the HTTP transport knobs. The same values as the S3 client's `connect_timeout_ms` and
/// `request_timeout_ms` (`S3::DEFAULT_CONNECT_TIMEOUT_MS` / `S3::DEFAULT_REQUEST_TIMEOUT_MS`), which
/// are what the shared `gcs()` / `ENGINE = GCS` argument grammar accepts. They are repeated here
/// instead of included, because the native backend must build without the S3 library.
inline constexpr UInt64 DEFAULT_GCS_CONNECT_TIMEOUT_MS = 1000;
inline constexpr UInt64 DEFAULT_GCS_REQUEST_TIMEOUT_MS = 30000;
/// Same value as `S3::DEFAULT_MAX_CONNECTIONS`, repeated for the same reason.
inline constexpr UInt64 DEFAULT_GCS_MAX_CONNECTIONS = 1024;
/// Keep-alive policy of the pooled HTTP connections. Same values as `S3::DEFAULT_KEEP_ALIVE_TIMEOUT`
/// and `S3::DEFAULT_KEEP_ALIVE_MAX_REQUESTS`, repeated for the same reason.
inline constexpr UInt64 DEFAULT_GCS_KEEP_ALIVE_TIMEOUT = 5;
inline constexpr UInt64 DEFAULT_GCS_KEEP_ALIVE_MAX_REQUESTS = 100;
/// How many times a failed request is retried before the error is reported. The SDK's own default is
/// `LimitedTimeRetryPolicy(15 minutes)`, which sits *above* `request_timeout_ms` and does not observe
/// query cancellation, so a transient failure could keep a cancelled query retrying for a quarter of
/// an hour. A bounded number of attempts keeps the worst case a small multiple of the request timeout.
inline constexpr UInt64 DEFAULT_GCS_RETRY_ATTEMPTS = 10;

/// Parsed configuration of a native Google Cloud Storage object storage backend.
///
/// This mirrors, on the native `google-cloud-cpp` side, the subset of the S3-compatibility
/// authentication surface that makes sense for the native JSON API. HMAC access-key/secret pairs
/// are inherently an S3-XML-API concept and are not represented here — the native backend uses
/// OAuth2 / service-account / Application Default Credentials instead.
struct GCSObjectStorageSettings
{
    /// Bucket name (the GCS "namespace").
    String bucket;
    /// Common object-key prefix inside the bucket (always empty or ending with '/').
    String key_prefix;
    /// Optional REST endpoint override. Empty means the default `https://storage.googleapis.com`.
    /// Set it to point at the GCS emulator / fake-gcs-server. `CLOUD_STORAGE_EMULATOR_ENDPOINT` in the
    /// server's environment overrides it (the SDK gives that variable precedence over any endpoint).
    String endpoint_override;

    /// --- Authentication (mutually resolved in getGCSClient, in this priority order) ---

    /// Anonymous access (public buckets / emulator). Equivalent to the S3 `NOSIGN`.
    bool no_sign_request = false;
    /// Inline service-account JSON key.
    String service_account_key;
    /// Path to a service-account JSON key file.
    String service_account_key_file;
    /// A static OAuth2 access token (bearer). No surface sets it: a bearer token cannot be renewed, so
    /// `loadFromConfig` rejects it rather than letting a disk stop working when it expires, and the
    /// shared `s3` argument grammar has no key for it. It is still parsed (and rejected) so that an
    /// `<access_token>` in a disk section is reported instead of silently ignored.
    String access_token;
    Int64 access_token_expires_in_seconds = 3600;
    /// "Authorized user" refresh-token triple (the same one the S3-compat `gcp_oauth` client uses).
    /// The triple itself is the credential: the transport exchanges it for an access token and
    /// renews that token whenever it nears expiry (see `ClickHouse::PocoRestAuthorizedUserOption`),
    /// so it is usable by a long-lived disk as well as by a query.
    String google_adc_client_id;
    String google_adc_client_secret;
    String google_adc_refresh_token;
    /// Where the refresh token is exchanged. Empty means Google's own OAuth 2.0 endpoint
    /// (the `/token` endpoint of host `oauth2.googleapis.com`), which is what a real deployment uses; an override is
    /// for a private token endpoint, and it is validated against `remote_url_allow_hosts` like the
    /// storage endpoint is. Disk-only: the shared `s3` argument grammar has no key for it.
    String google_adc_token_uri;

    /// --- HTTP transport ---

    /// Extra HTTP headers sent with every request: the `headers(...)` argument and the `<header>`
    /// entries of the endpoint configuration on the SQL surface, `<header>` entries of the disk
    /// section for a disk.
    HTTPHeaderEntries headers;
    /// TCP connection timeout of a request.
    UInt64 connect_timeout_ms = DEFAULT_GCS_CONNECT_TIMEOUT_MS;
    /// Send / receive timeout of a request.
    UInt64 request_timeout_ms = DEFAULT_GCS_REQUEST_TIMEOUT_MS;
    /// Upper bound on the connections the transport keeps pooled per endpoint, from the
    /// `max_connections` key of a `gcs` disk section (the key is obsolete in `S3AuthSettings`, so the
    /// `gcs` table function and named collections always leave the default). Sessions are opened on demand and
    /// only pooled on release, so this bounds the retained ones rather than the concurrent ones —
    /// the same meaning `ConnectionPoolSizeOption` has for the upstream transports.
    UInt64 max_connections = DEFAULT_GCS_MAX_CONNECTIONS;
    /// For how long, and for how many requests, a pooled connection is reused, from the
    /// `http_keep_alive_timeout` / `http_keep_alive_max_requests` keys of the shared argument grammar
    /// (the same keys the S3-compatibility path hands to its Poco sessions). `Poco::Net::HTTPClientSession`
    /// enforces both and reconnects when either is reached, so an operator's keep-alive policy survives
    /// switching `use_native_gcs` on. 0 means "no bound of this kind".
    UInt64 http_keep_alive_timeout = DEFAULT_GCS_KEEP_ALIVE_TIMEOUT;
    UInt64 http_keep_alive_max_requests = DEFAULT_GCS_KEEP_ALIVE_MAX_REQUESTS;
    /// Upper bound on the retries of one request, from the `retry_attempts` key of a disk section, or, on
    /// the SQL path, from an explicitly set `retry_attempts` / `s3_retry_attempts` request setting.
    /// 0 means "do not retry".
    UInt64 retry_attempts = DEFAULT_GCS_RETRY_ATTEMPTS;
    /// Request-rate limits: requests per second and burst of the GET requests, and of the PUT / POST /
    /// PATCH requests (uploads, copies); DELETE requests are not throttled. The same limits, with the
    /// same meaning and resolution, as the S3 transport's (`s3_max_get_rps`, `s3_max_get_burst`,
    /// `s3_max_put_rps`, `s3_max_put_burst`), so switching `use_native_gcs` on or moving a disk from
    /// `s3` to `gcs` keeps them. A zero rate means "unlimited"; the burst is already resolved (never 0
    /// when the rate is set). Every client built from the settings has its own token buckets.
    UInt64 max_get_rps = 0;
    UInt64 max_get_burst = 0;
    UInt64 max_put_rps = 0;
    UInt64 max_put_burst = 0;
    /// Proxy of the requests, resolved per request. Set from the disk section (the old
    /// `<gcs><proxy>` format, then the server-wide `<proxy>` / the environment) exactly like the S3
    /// disk does. Left unset on the SQL surface: `getGCSClient` then resolves the server-wide
    /// configuration itself, mirroring what `S3::ClientFactory` does for a non-disk client.
    std::shared_ptr<ProxyConfigurationResolver> proxy_resolver;
    /// Proxy of the token requests of the refresh-token credentials, resolved the same way for the
    /// scheme of `google_adc_token_uri`, which may differ from the scheme of the storage endpoint. The
    /// same object as `proxy_resolver` when the schemes match.
    std::shared_ptr<ProxyConfigurationResolver> token_proxy_resolver;
    /// Proxy of the token requests to an endpoint of the other scheme (`http` or `https`) than
    /// `google_adc_token_uri`, resolved from the disk in the same way. A service-account key names its
    /// own `token_uri`, whose scheme can be either, and its token exchange must still honour the
    /// disk-local `<proxy>`.
    std::shared_ptr<ProxyConfigurationResolver> other_scheme_token_proxy_resolver;

    /// Disk-only knobs.
    /// Whether this object storage backs a server-configured disk rather than the SQL surface.
    /// Only used to attribute request counters to the `DiskGCS*` profile events, mirroring how the
    /// S3 client's `isClientForDisk` splits `S3*` from `DiskS3*`.
    bool for_disk = false;
    bool read_only = false;
    /// The disk was created from user SQL by a session allowed to use server-managed credentials, and its
    /// resolved configuration relies on them (e.g. Application Default Credentials):
    /// the `_server_credentials_allowed` marker of its stored definition. A restricted session must not reuse
    /// such a disk behind a wrapper, see `validateResolvedGCSDiskCredentials`.
    bool server_credentials_allowed = false;
    /// Page size of the object listings (`maxResults`). 0 means "use the backend default".
    UInt64 list_object_keys_size = 1000;
    /// Largest object uploaded by a single `InsertObject` request; a larger one goes through a resumable
    /// upload, which costs an extra request to open the upload session. From the `max_single_part_upload_size`
    /// key of a disk section or of the S3 request settings, falling back to `s3_max_single_part_upload_size`,
    /// the same knob that decides between a single `PutObject` and a multipart upload on the S3 path.
    UInt64 max_single_part_upload_size = S3::DEFAULT_MAX_SINGLE_PART_UPLOAD_SIZE;

    /// Parse the settings from a disk config section (`config_prefix`), resolving the endpoint into
    /// bucket + key prefix and (for the refresh-token flow) minting an access token.
    static GCSObjectStorageSettings loadFromConfig(
        const Poco::Util::AbstractConfiguration & config,
        const String & config_prefix,
        const ContextPtr & context);

    /// Whether these settings resolve to the same GCS endpoint and identity as `other`, so that a
    /// single `google::cloud::storage::Client` can serve both. Used to decide when a server-side
    /// `RewriteObject` copy between two GCS storages is valid (it runs through one client only).
    /// Compares exactly the fields `getGCSClient` reads to build the client, except that a
    /// `service_account_key_file` on either side always answers "no": the file contents, not the
    /// path, are the credentials, and they can be rotated in place between two client constructions.
    [[nodiscard]] bool describesSameClientAs(const GCSObjectStorageSettings & other) const;

    /// Whether a client built from these settings must be rebuilt to match `other`, which is what
    /// `GCSObjectStorage::applyNewSettings` asks on every query of a table using a copy of a GCS disk
    /// storage (see `StorageObjectStorageConfiguration::update`). Unlike `describesSameClientAs`, this
    /// compares the inputs of `getGCSClient` as stored values: a `service_account_key_file` by its path
    /// and Application Default Credentials as equal, since rebuilding on every call would discard the
    /// token cache of the client. The proxy resolvers are excluded as well: a disk section yields fresh
    /// resolver objects on every parse, so a proxy change is picked up only by a forced rebuild (the
    /// config reload of a disk), as for `S3ObjectStorage`.
    [[nodiscard]] bool hasChangesAffectingClient(const GCSObjectStorageSettings & other) const;
};

/// Whether `host` is the default GCS host (`storage.googleapis.com`) or one of its virtual-hosted
/// subdomains (`<bucket>.storage.googleapis.com`). The comparison is on the whole parsed host, so a
/// host merely containing that string (e.g. `storage.googleapis.com.evil.example`) does not match.
bool isDefaultGCSHost(const String & host);

/// Whether a request of the native client to `uri` is allowed by `remote_url_allow_hosts`: either the
/// host is allowed, or the URL is a JSON API request, below `endpoint_path` (the path of the client's
/// endpoint), to a bucket that an `<s3_bucket>` entry allows at that host and port. A bucket entry
/// allows nothing else at the host, so a resumable-upload session URL the server hands out is only
/// followed to an allowed host or to the same allowed bucket.
bool isGCSRequestURLAllowed(const RemoteHostFilter & filter, const Poco::URI & uri, std::string_view endpoint_path);

/// Whether `endpoint` is the exact default GCS endpoint. A canonical host alone is not enough:
/// callers can intentionally use `http` or a custom port for a proxy or an emulator.
bool isDefaultGCSEndpoint(const String & endpoint);

/// The REST endpoint a client with this endpoint override (empty for none) sends the storage requests to.
String resolveGCSEndpoint(const String & endpoint_override);

/// Split a GCS endpoint into bucket, key prefix and an optional REST endpoint override.
/// Accepts `gs://bucket/prefix`, `https://storage.googleapis.com/bucket/prefix`, and
/// `http(s)://host[:port]/bucket/prefix` (the last is treated as an emulator endpoint override).
void parseGCSEndpoint(const String & endpoint, String & bucket, String & key_prefix, String & endpoint_override);

/// Which of the mutually exclusive authentication modes of GCSObjectStorageSettings wins.
enum class GCSCredentialSource
{
    /// `no_sign_request`: anonymous access.
    Anonymous,
    /// Inline service-account JSON key.
    ServiceAccountKey,
    /// Service-account JSON key read from a file.
    ServiceAccountKeyFile,
    /// A bearer access token supplied directly. Cannot be renewed.
    AccessToken,
    /// The `google_adc_*` "authorized user" refresh-token triple, exchanged for an access token by the
    /// transport, which renews it as it nears expiry.
    RefreshToken,
    /// Nothing was configured: Application Default Credentials.
    ApplicationDefault,
};

/// The single definition of the authentication priority order, so every consumer that has to know which
/// of the mutually exclusive modes a configuration selects agrees with `getGCSClient`.
GCSCredentialSource chooseGCSCredentialSource(const GCSObjectStorageSettings & settings);

/// Reject server-managed Application Default Credentials for a native GCS client reached from a
/// restricted user query. Native GCS deliberately shares the existing S3 restriction setting: both
/// credential sources can resolve the identity of the server process rather than one supplied by SQL.
void checkGCSCredentialsAllowedInUserQuery(const GCSObjectStorageSettings & settings, const ContextPtr & context);

/// Reject a `google_adc_*` refresh-token triple that is only partially specified. The three settings are
/// one credential, so two of them are always a configuration mistake rather than a mode selection.
/// Shared by the disk and table-function paths.
void validateGCSRefreshTokenTriple(const GCSObjectStorageSettings & settings);

/// Wrap a proxy resolver into the callback the Poco-based REST transport of google-cloud-cpp asks
/// for (`ClickHouse::PocoRestProxyConfigProviderOption`): every request resolves the proxy again, so
/// a rotating proxy list or a remote resolver behaves the same way it does for S3 and HTTP. Returns
/// an empty function for a null resolver, which the transport reads as "no proxy".
std::function<Poco::Net::HTTPClientSession::ProxyConfig(const Poco::URI &)> makeGCSProxyConfigProvider(
    const std::shared_ptr<ProxyConfigurationResolver> & resolver);

/// Whether `host` is a metadata service that has to be reached directly rather than through a proxy: the
/// GCE/GKE metadata server (`gce_metadata_host`), a link-local address (such as 169.254.169.254, the
/// metadata service of GCE, EC2 and others), or the IPv6 endpoint of the EC2 instance metadata service.
bool isGCSDirectOnlyMetadataHost(const String & host, const String & gce_metadata_host);

/// The same for the token requests of Application Default Credentials, which go to several kinds of
/// destinations: the token endpoints of an ADC file (e.g. the `token_uri` of an `authorized_user` file,
/// the IAM Credentials API that an `impersonated_service_account` file gets its tokens from),
/// which have to go through the configured proxy like every other external request, and metadata
/// services (`isGCSDirectOnlyMetadataHost`), which must keep being reached directly. The proxy of each
/// request is resolved for its own scheme, by `https_resolver` or `http_resolver`: an AWS
/// `external_account` file, for one, makes plain HTTP requests to the EC2 instance metadata service.
std::function<Poco::Net::HTTPClientSession::ProxyConfig(const Poco::URI &)> makeGCSApplicationDefaultProxyConfigProvider(
    const std::shared_ptr<ProxyConfigurationResolver> & https_resolver,
    const std::shared_ptr<ProxyConfigurationResolver> & http_resolver,
    const String & gce_metadata_host);

/// The other half of that plumbing (`ClickHouse::PocoRestProxyErrorReportOption`): a failed request is
/// reported back to the resolver that handed the proxy out, which is what makes
/// `RemoteProxyConfigurationResolver` drop the proxy it cached instead of keeping it until the TTL of
/// its list expires. Returns an empty function for a null resolver.
std::function<void(const Poco::Net::HTTPClientSession::ProxyConfig &)> makeGCSProxyErrorReporter(
    const std::shared_ptr<ProxyConfigurationResolver> & resolver);

/// Resolve a request-rate limit the way `S3RequestSettings::finishInit` does: the rate from the
/// configuration if it is set there, otherwise from the query-level setting; the burst from the
/// configuration if it is set there, otherwise from the query-level burst setting, otherwise
/// `Throttler::default_burst_seconds` times the rate. A zero rate leaves both at zero ("unlimited").
void resolveGCSRequestRateLimit(
    std::optional<UInt64> configured_rps, std::optional<UInt64> configured_burst,
    UInt64 setting_rps, UInt64 setting_burst,
    UInt64 & rps, UInt64 & burst);

/// Build the GCS credentials the settings authenticate with, following the priority order of
/// `chooseGCSCredentialSource`. Exposed separately from `getGCSClient` so that a consumer which
/// needs the credentials themselves — rather than a client built from them — cannot disagree with
/// the client about which authentication mode the settings select.
/// `service_account_key` is the JSON key for a service-account source (the inline key, or the contents
/// of the key file read by the caller), so that it is read once per client.
/// `token_request_options` configure the requests a credential makes on its own behalf (a token
/// exchange), separately from the storage requests.
std::shared_ptr<google::cloud::Credentials> makeGCSCredentials(
    const GCSObjectStorageSettings & settings, const String & service_account_key, google::cloud::Options token_request_options = {});

/// The same, reading the service-account key from the settings (the inline key, or the key file) itself,
/// for a consumer that needs only the credentials and builds no client from these settings.
std::shared_ptr<google::cloud::Credentials> makeGCSCredentials(const GCSObjectStorageSettings & settings);

/// Build a native GCS storage client from the parsed settings. The resolved network destination
/// (`CLOUD_STORAGE_EMULATOR_ENDPOINT` when the server's environment sets it, else the endpoint
/// override, else the default GCS endpoint) and a token endpoint the configuration picks (a
/// non-default `google_adc_token_uri`, or the `token_uri` of a service-account key) are validated
/// against the context's `RemoteHostFilter` (`remote_url_allow_hosts`) before the client is constructed.
std::unique_ptr<google::cloud::storage::Client> getGCSClient(const GCSObjectStorageSettings & settings, const ContextPtr & context);

/// Build the object-storage key generator for a GCS disk (mirrors S3's getKeyGenerator, but keyed on
/// the parsed prefix instead of an S3::URI).
ObjectStorageKeyGeneratorPtr getGCSKeyGenerator(
    const String & key_prefix,
    const Poco::Util::AbstractConfiguration & config,
    const String & config_prefix);

}

#endif
