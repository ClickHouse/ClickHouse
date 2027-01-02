#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageFactory.h>

#if USE_AWS_S3
#include <Disks/DiskObjectStorage/ObjectStorages/S3/DiskS3Utils.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/diskSettings.h>
#endif

#if USE_HDFS
#include <Disks/DiskObjectStorage/ObjectStorages/HDFS/HDFSObjectStorage.h>
#include <Storages/ObjectStorage/HDFS/HDFSCommon.h>
#endif

#if USE_AZURE_BLOB_STORAGE
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#include <Disks/getDiskConfigurationFromAST.h>
#endif

#if USE_GOOGLE_CLOUD
#include <Disks/DiskObjectStorage/ObjectStorages/GCS/GCSObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/GCS/gcsSettings.h>
#endif

#include <Disks/DiskObjectStorage/ObjectStorages/Web/WebObjectStorage.h>
#include <Disks/DiskFromAST.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/BorrowFromCache/BorrowFromCacheObjectStorage.h>
#include <Disks/loadLocalDiskConfig.h>
#include <IO/parseURI.h>

#include <Interpreters/FileCache/FileCacheFactory.h>

#include <Interpreters/Context.h>
#include <Common/LoggingFormatStringHelpers.h>
#include <Common/RemoteHostFilter.h>
#include <Common/logger_useful.h>

#include <Common/Macros.h>

#include <Poco/URI.h>

#include <Core/ServerSettings.h>
#include <Core/Settings.h>

#include <filesystem>
#include <set>
#include <utility>

#include <fmt/ranges.h>

namespace fs = std::filesystem;

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 hdfs_replication;
}

namespace ServerSetting
{
    extern const ServerSettingsBool s3_load_table_anonymously_if_credentials_restricted;
}

namespace ErrorCodes
{
    extern const int NO_ELEMENTS_IN_CONFIG;
    extern const int UNKNOWN_ELEMENT_IN_CONFIG;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

#if USE_AWS_S3

namespace S3AuthSetting
{
    extern const S3AuthSettingsS3UriStyle uri_style;
}

#endif

ObjectStorageFactory & ObjectStorageFactory::instance()
{
    static ObjectStorageFactory factory;
    return factory;
}

void ObjectStorageFactory::registerObjectStorageType(const std::string & type, ObjectStorageType storage_type, Creator creator)
{
    if (!registry.emplace(type, RegisteredType{storage_type, std::move(creator)}).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ObjectStorageFactory: the metadata type '{}' is not unique", type);
}

ObjectStoragePtr ObjectStorageFactory::create(
    const std::string & name,
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    const ContextPtr & context,
    bool run_access_check,
    bool run_local_paths_check,
    RemoteHostFilterCheck remote_host_filter_check,
    bool attach) const
{
    std::string type;
    if (config.has(config_prefix + ".object_storage_type"))
        type = config.getString(config_prefix + ".object_storage_type");
    else if (config.has(config_prefix + ".type")) /// .type -- for compatibility.
        type = config.getString(config_prefix + ".type");
    else
    {
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "Expected `object_storage_type` in config");
    }

    const auto it = registry.find(type);

    if (it == registry.end())
    {
        throw Exception(ErrorCodes::UNKNOWN_ELEMENT_IN_CONFIG,
                        "ObjectStorageFactory: unknown object storage type: {}", type);
    }

    /// Before the object storage is built: building it may already send requests to the endpoint.
    if (remote_host_filter_check == RemoteHostFilterCheck::Enforce)
        DiskFromAST::checkObjectStorageSourceAccess(it->second.storage_type, context);

    auto object_storage
        = it->second.creator(name, config, config_prefix, context, run_access_check, run_local_paths_check, remote_host_filter_check, attach);
    chassert(object_storage->getType() == it->second.storage_type);
    return object_storage;
}

/// A custom disk with an endpoint that remote_url_allow_hosts does not allow: a log line per disk
/// and one system.warnings entry that lists all such disks. `endpoint` is what `allow_list_entry`
/// (an <s3_bucket> or <host> element) has to allow.
[[maybe_unused]] static void warnAboutDiskNotAllowedByRemoteHostFilter(
    const std::string & disk_name, const std::string & endpoint, const std::string & allow_list_entry, const ContextPtr & global_context)
{
    LOG_WARNING(
        getLogger("ObjectStorageFactory"),
        "Custom disk `{}` uses endpoint `{}` that is not allowed by `remote_url_allow_hosts`. The disk was created before "
        "this check and is kept while loading existing metadata (server start or UNDROP). Add `{}` "
        "to the list or recreate the tables that use it.",
        disk_name, endpoint, allow_list_entry);

    /// system.warnings keeps one message per type, so the message lists all disks seen so far.
    /// No lock: disk creation runs under storage_policies_mutex in Context::getOrCreateDisk.
    static std::set<std::string> disks;
    disks.insert(fmt::format("`{}` -> `{}`", disk_name, endpoint));
    global_context->addOrUpdateWarningMessage(
        Context::WarningType::CUSTOM_DISK_NOT_ALLOWED_BY_REMOTE_URL_ALLOW_HOSTS,
        PreformattedMessage::create(
            "Custom disks with endpoints that are not allowed by `remote_url_allow_hosts` were kept while loading existing "
            "metadata (server start or UNDROP): {}. Add `<s3_bucket>host/bucket</s3_bucket>` (S3) or `<host>host</host>` "
            "(Azure, HDFS) entries for them or recreate the tables that use them.",
            fmt::join(disks, ", ")));
}

#if USE_AWS_S3
namespace
{

S3::URI getS3URI(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix, const ContextPtr & context, S3UriStyle uri_style)
{
    String endpoint = context->getMacros()->expand(config.getString(config_prefix + ".endpoint"));
    String endpoint_subpath;
    if (config.has(config_prefix + ".endpoint_subpath"))
        endpoint_subpath = context->getMacros()->expand(config.getString(config_prefix + ".endpoint_subpath"));

    S3::URI uri((fs::path(endpoint) / endpoint_subpath).string(), false, true, uri_style);

    /// An empty key remains empty.
    if (!uri.key.empty() && !uri.key.ends_with('/'))
        uri.key.push_back('/');

    return uri;
}

}

static std::string getEndpoint(
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        const ContextPtr & context)
{
    return context->getMacros()->expand(config.getString(config_prefix + ".endpoint"));
}

/// host[:port]/bucket of an S3 endpoint, as in an <s3_bucket> entry.
static std::string getS3BucketEntry(const S3::URI & uri)
{
    return Poco::URI(uri.endpoint).getAuthority() + "/" + uri.bucket;
}

static void registerS3ObjectStorage(ObjectStorageFactory & factory)
{
     auto creator = [](
        const std::string & name,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        const ContextPtr & context,
        bool /* run_access_check */,
        bool /* run_local_paths_check */,
        RemoteHostFilterCheck remote_host_filter_check,
        bool /* attach */) -> ObjectStoragePtr
    {
        auto s3_capabilities = getCapabilitiesFromConfig(config, config_prefix);
        auto endpoint = getEndpoint(config, config_prefix, context);
        auto settings = std::make_unique<S3Settings>();
        settings->loadFromConfigForObjectStorage(config, config_prefix, context->getSettingsRef(), parseURI(endpoint).getScheme(), true);
        auto uri = getS3URI(config, config_prefix, context, settings->auth_settings[S3AuthSetting::uri_style]);
        /// A new custom disk with such an endpoint is rejected in `getOrCreateCustomDisk`.
        if (uri.user_info_ignored)
            LOG_WARNING(
                getLogger("ObjectStorageFactory"),
                "The endpoint of disk `{}` has user information. User information is not supported in an S3 URL, so it is "
                "ignored. Remove it from the disk definition.",
                name);
        /// The endpoint of a disk created in SQL is user input, so it is subject to `remote_url_allow_hosts`
        /// like the URL of an `s3` table; checked before the client is built, which already talks to the endpoint.
        /// For a disk loaded from existing metadata a rejection is only reported: throwing here would fail
        /// the table load, or the server start for a database metadata disk.
        if (remote_host_filter_check != RemoteHostFilterCheck::None
            && !uri.checkRemoteHostFilter(
                context->getGlobalContext()->getRemoteHostFilter(),
                /* throw_on_error */ remote_host_filter_check == RemoteHostFilterCheck::Enforce))
        {
            const auto s3_bucket_entry = getS3BucketEntry(uri);
            warnAboutDiskNotAllowedByRemoteHostFilter(
                name, s3_bucket_entry, fmt::format("<s3_bucket>{}</s3_bucket>", s3_bucket_entry), context->getGlobalContext());
        }
        auto client = getClient(endpoint, *settings, context, /* for_disk_s3 */ true, name);
        auto key_generator = getKeyGenerator(uri, config, config_prefix);

        return std::make_shared<S3ObjectStorage>(std::move(client), std::move(settings), uri, s3_capabilities, key_generator, name);
    };

    factory.registerObjectStorageType("s3", ObjectStorageType::S3, creator);
    factory.registerObjectStorageType("s3_with_keeper", ObjectStorageType::S3, creator);
    factory.registerObjectStorageType("s3_plain", ObjectStorageType::S3, creator);
    factory.registerObjectStorageType("s3_plain_rewritable", ObjectStorageType::S3, creator);
}

#endif

#if USE_HDFS
static void registerHDFSObjectStorage(ObjectStorageFactory & factory)
{
    factory.registerObjectStorageType(
        "hdfs",
        ObjectStorageType::HDFS,
        [](const std::string & name,
           const Poco::Util::AbstractConfiguration & config,
           const std::string & config_prefix,
           const ContextPtr & context,
           bool /* run_access_check */,
           bool /* run_local_paths_check */,
           RemoteHostFilterCheck remote_host_filter_check,
           bool /* attach */) -> ObjectStoragePtr
        {
            auto uri = context->getMacros()->expand(config.getString(config_prefix + ".endpoint"));
            checkHDFSURL(uri);
            if (uri.back() != '/')
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "HDFS path must ends with '/', but '{}' doesn't.", uri);

            /// Checked before `HDFSObjectStorage` connects; a disk loaded from existing metadata is only reported.
            if (remote_host_filter_check != RemoteHostFilterCheck::None)
            {
                const Poco::URI endpoint_uri = parseURI(uri);
                if (!context->getGlobalContext()->getRemoteHostFilter().checkURL(
                        endpoint_uri, /* throw_on_error */ remote_host_filter_check == RemoteHostFilterCheck::Enforce))
                    warnAboutDiskNotAllowedByRemoteHostFilter(
                        name, endpoint_uri.getAuthority(), fmt::format("<host>{}</host>", endpoint_uri.getHost()),
                        context->getGlobalContext());
            }

            std::unique_ptr<HDFSObjectStorageSettings> settings = std::make_unique<HDFSObjectStorageSettings>(
                config.getUInt64(config_prefix + ".min_bytes_for_seek", 1024 * 1024), context->getSettingsRef()[Setting::hdfs_replication]);

            /// The datanodes, which the namenode returns, are checked for a disk whose endpoint is checked, while the list allows it.
            const auto datanode_check = remote_host_filter_check == RemoteHostFilterCheck::None
                ? HDFSDatanodeCheck::Never : HDFSDatanodeCheck::WhileEndpointIsAllowed;
            return std::make_shared<HDFSObjectStorage>(uri, std::move(settings), config, /* lazy_initialize */false, name, datanode_check);
        });
}
#endif

#if USE_AZURE_BLOB_STORAGE
static void registerAzureObjectStorage(ObjectStorageFactory & factory)
{
    auto creator = [](
        const std::string & name,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        const ContextPtr & context,
        bool /* run_access_check */,
        bool /* run_local_paths_check */,
        RemoteHostFilterCheck remote_host_filter_check,
        bool /* attach */) -> ObjectStoragePtr
    {
        auto azure_settings = AzureBlobStorage::getRequestSettings(config, config_prefix, context->getSettingsRef());

        /// AzureObjectStorage::getCommonKeyPrefix() was not implemented previousely by mistake and was always returning an empty string.
        /// However, we use this string as ZooKeeper path for disk with metadata in Keeper.
        /// So, all instances of azure-with-keeper were using the same (empty, or root) path.
        /// We keep using empty prefix by default for compatibility, but allow to configure another one
        const String & common_key_prefix = config.getString(config_prefix + ".common_key_prefix_for_azure", "");

        /// A custom disk is configured at the root, where `validateResolvedAzureDiskCredentials` has written the decision.
        const bool server_credentials_allowed = hasAzureServerCredentialsMarker(config);

        AzureBlobStorage::ConnectionParams params
        {
            .endpoint = AzureBlobStorage::processEndpoint(config, config_prefix),
            .auth_method = AzureBlobStorage::getAuthMethod(config, config_prefix),
            .client_options = AzureBlobStorage::getClientOptions(context, context->getSettingsRef(), *azure_settings, /*for_disk=*/ true),
            .blob_metadata = {},
            /// Only a custom disk, `disk(...)` in user SQL, is checked; a disk from the server config may use the server's identity.
            .forbid_implicit_credentials = remote_host_filter_check != RemoteHostFilterCheck::None
                && !server_credentials_allowed && context->shouldRestrictUserQueryS3Credentials(),
            /// A custom disk loaded from existing metadata gets no credentials instead of failing the table load.
            .anonymous_fallback_for_server_credentials = remote_host_filter_check == RemoteHostFilterCheck::Warn
                && context->getGlobalContext()->getServerSettings()[ServerSetting::s3_load_table_anonymously_if_credentials_restricted],
            .follows_session_restriction = false,
            /// A disk takes the workload identity from the environment (`use_workload_identity`).
            .workload_identity_client_id = {},
            .workload_identity_tenant_id = {},
        };

        /// As for S3: a disk loaded from existing metadata is only reported, so that it fails neither
        /// the table load nor the server start.
        if (remote_host_filter_check != RemoteHostFilterCheck::None)
        {
            for (const auto & uri : AzureObjectStorage::getURIsForRemoteHostFilter(params))
                if (!context->getRemoteHostFilter().checkURL(
                        uri, /* throw_on_error */ remote_host_filter_check == RemoteHostFilterCheck::Enforce))
                    warnAboutDiskNotAllowedByRemoteHostFilter(
                        name, uri.getAuthority(), fmt::format("<host>{}</host>", uri.getHost()), context->getGlobalContext());
        }

        const bool drop_credentials = params.checkOrDropServerManagedCredentials();
        if (drop_credentials)
            LOG_WARNING(
                getLogger("ObjectStorageFactory"),
                "Loading the dynamic Azure disk {} with a client that has no credentials: it uses the server's own "
                "identity, which is restricted for user queries (s3_allow_server_credentials_in_user_queries = 0). "
                "The disk stays inaccessible; set s3_load_table_anonymously_if_credentials_restricted = 0 to fail "
                "loading instead.",
                name);

        auto location = AzureObjectStorage::getObjectsLocation(params);
        return std::make_shared<AzureObjectStorage>(
            name,
            /// A client without credentials must not probe or create the container: the denied request would fail the load.
            AzureBlobStorage::getContainerClient(params, /*readonly=*/ drop_credentials), std::move(azure_settings),
            params, location.objects_namespace, location.description, common_key_prefix);
    };

    factory.registerObjectStorageType("azure_blob_storage", ObjectStorageType::Azure, creator);
    factory.registerObjectStorageType("azure", ObjectStorageType::Azure, creator);
    factory.registerObjectStorageType("azure_plain", ObjectStorageType::Azure, creator);
    factory.registerObjectStorageType("azure_plain_rewritable", ObjectStorageType::Azure, creator);
}
#endif

static void registerWebObjectStorage(ObjectStorageFactory & factory)
{
    factory.registerObjectStorageType("web", ObjectStorageType::Web, [](
        const std::string & /* name */,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        const ContextPtr & context,
        bool /* run_access_check */,
        bool /* run_local_paths_check */,
        RemoteHostFilterCheck /* remote_host_filter_check */,
        bool /* attach */) -> ObjectStoragePtr
    {
        auto uri = context->getMacros()->expand(config.getString(config_prefix + ".endpoint"));
        if (!uri.ends_with('/'))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "URI must end with '/', but '{}' doesn't.", uri);
        try
        {
            Poco::URI poco_uri(uri);
        }
        catch (const Poco::Exception & e)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Bad URI: `{}`. Error: {}", uri, e.what());
        }

        return std::make_shared<WebObjectStorage>(uri, "", context);
    });
}

#if USE_GOOGLE_CLOUD
static void registerGCSObjectStorage(ObjectStorageFactory & factory)
{
    auto creator = [](
        const std::string & name,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        const ContextPtr & context,
        bool /* run_access_check */,
        bool /* run_local_paths_check */,
        RemoteHostFilterCheck /* remote_host_filter_check */,
        bool /* attach */) -> ObjectStoragePtr
    {
        /// `getGCSClient` checks the endpoint against `remote_url_allow_hosts` for every disk.
        auto settings = GCSObjectStorageSettings::loadFromConfig(config, config_prefix, context);
        auto endpoint = context->getMacros()->expand(config.getString(config_prefix + ".endpoint"));
        auto client = getGCSClient(settings, context);
        auto key_generator = getGCSKeyGenerator(settings.key_prefix, config, config_prefix);

        return std::make_shared<GCSObjectStorage>(std::move(client), std::move(settings), endpoint, key_generator, name);
    };

    factory.registerObjectStorageType("gcs", ObjectStorageType::GCS, creator);
}
#endif

static void registerLocalObjectStorage(ObjectStorageFactory & factory)
{
    auto creator = [](
        const std::string & name,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        const ContextPtr & context,
        bool /* run_access_check */,
        bool run_local_paths_check,
        RemoteHostFilterCheck /* remote_host_filter_check */,
        bool /* attach */) -> ObjectStoragePtr
    {
        String object_key_prefix;
        UInt64 keep_free_space_bytes = 0;
        loadDiskLocalConfig(name, config, config_prefix, context, object_key_prefix, keep_free_space_bytes);

        if (run_local_paths_check)
            checkCustomLocalDiskPath(object_key_prefix, context);

        /// keys are mapped to the fs, object_key_prefix is a directory also
        fs::create_directories(object_key_prefix);

        bool read_only = config.getBool(config_prefix + ".readonly", false);
        LocalObjectStorageSettings settings(name, object_key_prefix, read_only);

        return std::make_shared<LocalObjectStorage>(settings);
    };

    factory.registerObjectStorageType("local_blob_storage", ObjectStorageType::Local, creator);
    factory.registerObjectStorageType("local", ObjectStorageType::Local, creator);
    factory.registerObjectStorageType("local_plain", ObjectStorageType::Local, creator);
    factory.registerObjectStorageType("local_plain_rewritable", ObjectStorageType::Local, creator);
}

static void registerBorrowFromCacheObjectStorage(ObjectStorageFactory & factory)
{
    factory.registerObjectStorageType("borrow_from_cache", ObjectStorageType::BorrowFromCache, [](
        const std::string & name,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        const ContextPtr & context,
        bool /* run_access_check */,
        bool /* run_local_paths_check */,
        RemoteHostFilterCheck /* remote_host_filter_check */,
        bool attach) -> ObjectStoragePtr
    {
        auto cache_name = config.getString(config_prefix + ".cache_name");

        /// The cache is resolved lazily (see `BorrowFromCacheObjectStorage`). On a fresh `CREATE`
        /// the referenced cache must already exist, so fail loudly if it is missing. On `ATTACH`
        /// (server restart or an explicit `ATTACH`) the cache may not be registered yet: custom
        /// DDL disks are materialized lazily and in an unspecified order, so the cache-creating
        /// disk can load after this one, or it may have been dropped entirely. A `borrow_from_cache`
        /// table is ephemeral by design -- its data lives only in node-local cache segments that do
        /// not survive a restart -- so the reattached table is necessarily empty. Bringing the disk
        /// up read-only when the cache is absent (instead of throwing) lets the empty table load
        /// without aborting server startup; the disk becomes writable once the cache appears.
        ///
        /// Disks defined in the server configuration are created by `DiskSelector` with
        /// `attach = false` even during server startup, but they need the same leniency: the
        /// cache-defining part of the configuration may have been removed while the disk (and
        /// tables on it) remained, and aborting `DiskSelector::initialize` would prevent the
        /// server from starting at all. While the server is starting, treat a missing cache like
        /// an `ATTACH`; strict validation applies to disks created on a running server (a fresh
        /// custom DDL disk, or a new disk added by a configuration reload).
        bool server_is_starting = context->getApplicationType() == Context::ApplicationType::SERVER
            && !context->isServerCompletelyStarted();
        if (!attach && !server_is_starting && !FileCacheFactory::instance().tryGet(cache_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Filesystem cache '{}' not found for borrow_from_cache object storage '{}'", cache_name, name);

        return std::make_shared<BorrowFromCacheObjectStorage>(name, cache_name);
    });
}

void registerObjectStorages();

void registerObjectStorages()
{
    auto & factory = ObjectStorageFactory::instance();

#if USE_AWS_S3
    registerS3ObjectStorage(factory);
#endif

#if USE_HDFS
    registerHDFSObjectStorage(factory);
#endif

#if USE_AZURE_BLOB_STORAGE
    registerAzureObjectStorage(factory);
#endif

#if USE_GOOGLE_CLOUD
    registerGCSObjectStorage(factory);
#endif

    registerWebObjectStorage(factory);
    registerLocalObjectStorage(factory);
    registerBorrowFromCacheObjectStorage(factory);
}

void ObjectStorageFactory::clearRegistry()
{
    registry.clear();
}
}
